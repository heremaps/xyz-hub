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

package com.here.xyz.jobs.service;

import static com.here.xyz.jobs.RuntimeInfo.State.CANCELLED;
import static com.here.xyz.jobs.RuntimeInfo.State.CANCELLING;
import static com.here.xyz.jobs.RuntimeInfo.State.FAILED;
import static com.here.xyz.jobs.RuntimeInfo.State.PENDING;
import static com.here.xyz.jobs.RuntimeInfo.State.RESUMING;
import static com.here.xyz.jobs.RuntimeInfo.State.RUNNING;
import static com.here.xyz.jobs.RuntimeInfo.State.SUCCEEDED;
import static com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerStatePatch;
import static com.here.xyz.jobs.steps.execution.RunEmrJob.globalStepIdFromEmrJobName;
import static com.here.xyz.jobs.util.AwsClientFactory.emrServerlessClient;
import static io.netty.handler.codec.http.HttpResponseStatus.BAD_REQUEST;
import static io.netty.handler.codec.http.HttpResponseStatus.NOT_FOUND;
import static io.netty.handler.codec.http.HttpResponseStatus.NO_CONTENT;
import static io.netty.handler.codec.http.HttpResponseStatus.OK;
import static io.vertx.core.http.HttpMethod.DELETE;
import static io.vertx.core.http.HttpMethod.GET;
import static io.vertx.core.http.HttpMethod.POST;
import static io.vertx.core.http.HttpMethod.PUT;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.config.JobConfigClient;
import com.here.xyz.jobs.RuntimeInfo;
import com.here.xyz.jobs.RuntimeInfo.State;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.execution.EmrJobRunFailure;
import com.here.xyz.jobs.steps.execution.ErrorCauseResolver;
import com.here.xyz.jobs.steps.execution.JobExecutor;
import com.here.xyz.jobs.steps.execution.SFNInspector;
import com.here.xyz.jobs.steps.outputs.Output;
import com.here.xyz.util.service.Core;
import com.here.xyz.util.service.HttpException;
import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import software.amazon.awssdk.services.emrserverless.model.GetJobRunRequest;
import software.amazon.awssdk.services.emrserverless.model.JobRun;

public class JobAdminApi extends JobApiBase {
  private static final String ADMIN_JOBS = "/admin/jobs";
  private static final String ADMIN_JOB = ADMIN_JOBS + "/:jobId";
  private static final String ADMIN_JOB_STEPS = ADMIN_JOB + "/steps";
  private static final String ADMIN_JOB_OUTPUTS = ADMIN_JOB + "/outputs";
  private static final String ADMIN_JOB_STEP = ADMIN_JOB_STEPS + "/:stepId";
  private static final String ADMIN_JOB_STEP_STATUS = ADMIN_JOB_STEP + "/status";
  private static final String ADMIN_STATE_MACHINE_EVENTS = "/admin/state/events";
  private static final String ADMIN_SERVICE_SCHEDULER_STATE = "/admin/service/scheduler/state";

  public JobAdminApi(Router router) {
    router.route(GET, ADMIN_JOBS).handler(handleErrors(this::getJobs));
    router.route(GET, ADMIN_JOB).handler(handleErrors(this::getJob));
    router.route(GET, ADMIN_JOB_OUTPUTS).handler(handleErrors(this::getJobOutputs));
    router.route(DELETE, ADMIN_JOBS).handler(handleErrors(this::deleteJob));
    router.route(POST, ADMIN_JOB_STEPS).handler(handleErrors(this::postStep));
    router.route(GET, ADMIN_JOB_STEP).handler(handleErrors(this::getStep));
    router.route(POST, ADMIN_JOB_STEP_STATUS).handler(handleErrors(this::postStepStatus));
    router.route(POST, ADMIN_STATE_MACHINE_EVENTS).handler(handleErrors(this::postStateEvent));
    router.route(GET, ADMIN_SERVICE_SCHEDULER_STATE).handler(handleErrors(this::getSchedulerState));
    router.route(PUT, ADMIN_SERVICE_SCHEDULER_STATE).handler(handleErrors(this::putSchedulerState));
  }

  private void getJobs(RoutingContext context) {
    getJobs(context, true);
  }

  private void getJob(RoutingContext context) {
    loadJob(jobId(context))
        .onSuccess(job -> sendInternalResponse(context, OK.code(), job))
        .onFailure(t -> sendErrorResponse(context, t));
  }

  private void getJobOutputs(RoutingContext context) {
    loadJob(jobId(context))
        .compose(Job::loadAllOutputs)
        .onSuccess(outputs -> sendInternalResponse(context, OK.code(), outputs, new TypeReference<List<Output>>() {}))
        .onFailure(t -> sendErrorResponse(context, t));
  }

  private static Future<Job> loadJob(String jobId) {
    return Job.load(jobId)
        .compose(job -> job == null ? Future.failedFuture(new HttpException(NOT_FOUND, "The requested job does not exist.")) : Future.succeededFuture(job));
  }

  private void deleteJob(RoutingContext context) {
    Map<String, Object> jobItem = context.body().asJsonObject().getMap();
    JobConfigClient configClient = JobConfigClient.getInstance();
    configClient.hydrateJob(jobItem)
        .compose(job -> job.deleteJobResources().compose(v -> configClient.deleteStepConfigs(job.getId())))
        .onSuccess(v -> sendResponse(context, NO_CONTENT.code(), null))
        .onFailure(t -> sendErrorResponse(context, t));
  }

  private void postStep(RoutingContext context) throws HttpException {
    Step step = getStepFromBody(context);
    Future<Void> future = Future.succeededFuture();
    if (step.isPipeline()) {
      if (step.getStatus().getState() == FAILED) {
        future = loadJob(jobId(context))
            .onSuccess(job -> {
              job.getStatus()
                  .withState(step.getStatus().getState())
                  .withUpdatedAt(step.getStatus().getUpdatedAt())
                  .withErrorMessage(step.getStatus().getErrorMessage())
                  .withErrorCause(step.getStatus().getErrorCause())
                  .withErrorCode(step.getStatus().getErrorCode());
              JobService.callFinalizeObservers(job);
            })
            .mapEmpty();
      }
    }
    else
      future = loadJob(jobId(context))
          .compose(job -> job.updateStep(step).mapEmpty());

    future
        .onSuccess(v -> sendResponse(context, OK.code(), null))
        .onFailure(t -> sendErrorResponse(context, t));
  }

  private void getStep(RoutingContext context) {
    Job.loadStep(jobId(context), stepId(context))
        .compose(step -> step == null
            ? Future.failedFuture(new HttpException(NOT_FOUND, "Step is not present in the job"))
            : Future.succeededFuture(step))
        //NOTE: Serialize using the Internal view so runtime-only fields (e.g. the SFN taskToken & executionId) are included,
        //which allows a LambdaBasedStep to be re-hydrated in isolation (e.g. for a STATE_CHECK).
        .onSuccess(step -> sendInternalResponse(context, OK.code(), step))
        .onFailure(t -> sendErrorResponse(context, t));
  }

  private void postStepStatus(RoutingContext context) throws HttpException {
    RuntimeInfo status = deserializeFromBody(context, RuntimeInfo.class);
    loadJob(jobId(context))
        .compose(job -> job.updateStepStatus(stepId(context), status, true))
        .onSuccess(v -> sendResponse(context, OK.code(), null))
        .onFailure(t -> sendErrorResponse(context, t));
  }

  /**
   * The sample event format in the request:
   * {
   *   "id": "315c1398-40ff-a850-213b-158f73e60175",
   *   "detail-type": "Step Functions Execution Status Change",
   *   "source": "aws.states",
   *   "account": "123456789012",
   *   "time": "2019-02-26T19:42:21Z",
   *   "region": "us-east-1",
   *   "resources": ["arn:aws:states:us-east-1:123456789012:execution:state-machine-name:execution-name"],
   *   "detail": {
   *     "executionArn": "arn:aws:states:us-east-1:123456789012:execution:state-machine-name:execution-name",
   *     "stateMachineArn": "arn:aws:states:us-east-1:123456789012:stateMachine:state-machine",
   *     "name": "execution-name",
   *     "status": "RUNNING",
   *     "startDate": 1551225271984,
   *     "stopDate": null,
   *     "input": "{}",
   *     "output": null
   *   }
   * }
   *
   */
  private void postStateEvent(RoutingContext context) {
    JsonObject event = context.body().asJsonObject();

    if (event.containsKey("detail")) {
      String eventSource = event.getString("source");
      if ("aws.states".equals(eventSource))
        processSfnStateChangeEvent(event);
      else if ("aws.emr-serverless".equals(eventSource))
        processEmrJobStateChangeEvent(event);
      else
        logger.error("Unsupported event received: {}", event);
    }
    else
      logger.error("The event does not include a detail field: {}", event);

    sendResponse(context, NO_CONTENT.code(), null);
  }

  /**
   * The sample event format in the request:
   * {
   *   "id": "315c1398-40ff-a850-213b-158f73e60175",
   *   "detail-type": "Step Functions Execution Status Change",
   *   "source": "aws.states",
   *   "account": "123456789012",
   *   "time": "2019-02-26T19:42:21Z",
   *   "region": "us-east-1",
   *   "resources": ["arn:aws:states:us-east-1:123456789012:execution:state-machine-name:execution-name"],
   *   "detail": {
   *     "executionArn": "arn:aws:states:us-east-1:123456789012:execution:state-machine-name:execution-name",
   *     "stateMachineArn": "arn:aws:states:us-east-1:123456789012:stateMachine:state-machine",
   *     "name": "execution-name",
   *     "status": "RUNNING",
   *     "startDate": 1551225271984,
   *     "stopDate": null,
   *     "input": "{}",
   *     "output": null
   *   }
   * }
   *
   */
  static Future<Void> processSfnStateChangeEvent(JsonObject event) {
    /*
    Right now we set JobId as "name" of the state machine execution.
    If for some reason it changes, we should add the jobId to the "input" param and read it from there.
     */
    JsonObject detail = event.getJsonObject("detail");
    String jobId = detail.getString("name");
    String sfnStatus = detail.getString("status");
    String executionArn = detail.getString("executionArn");

    if (jobId == null)
      logger.error("The state machine event does not include a Job ID: {}", event);
    else if (sfnStatus == null)
      logger.error("The state machine event does not include a status: {}", event);
    else
      return loadJob(jobId)
          .compose(job -> {
            State newJobState = switch (sfnStatus) {
              case "SUCCEEDED" -> SUCCEEDED;
              case "ABORTED" -> CANCELLED;
              case "FAILED", "TIMED_OUT" -> FAILED;
              default -> null;
            };

            Future<Void> future = Future.succeededFuture();
            //Provides the job as it is stored after handling this event, for the finalization observers
            Future<Job> statusUpdate = Future.succeededFuture(job);
            if (newJobState != null) {
              if (newJobState == SUCCEEDED)
                JobExecutor.getInstance().deleteExecution(job.getExecutionId());
              else if (newJobState == FAILED) {
                if ("TIMED_OUT".equals(sfnStatus))
                  future = failCausingStep(job, "Timeout was exceeded of step", future, executionArn);
                else if ("States.Timeout".equals(detail.getString("error")))
                  //In Localstack an SFN CANCEL gets not detected properly and results in a timeout of the execution.
                  future = failCausingStep(job, "Async step timed out - No State-checks were received anymore (HeartBeat timeout)", future, executionArn);
                else if (isEmrCancelledManually(detail)) //TODO: That should be handled by the according incoming EMR cancellation event (see: #processEmrJobStateChangeEvent())
                  future = failCausingStep(job, "EMR execution was cancelled manually", future, executionArn);
                else if (isNativeEmrServiceError(detail)) {
                  job.getStatus().setErrorMessage("An EMR step failed because of an issue with the AWSEMRServerless service.");
                  future = failCausingStep(job, detail.getString("cause"), future, executionArn);
                }
                else {
                  /*
                  NOTE: This case handles any other failures of the SFN that are nothing unusual.
                  For these failures, the steps should've sent their failure as a step-update to the service already.
                  This handling only acts as a safeguard to ensure that the causing SFN step failure gets reflected in the job's step.
                  (e.g., in case of there would be issues with the step-sync)
                   */
                  future = failCausingStep(job, null, future, executionArn, true);
                  logger.info("[{}] Received job failure from SFN. Cause: {}", job.getId(), detail.getString("cause"));
                }
                future = setStepsToCancelled(job, future);
              }
              else if (newJobState == CANCELLED) //TODO: We should normally not cancel the SFN directly, but when we do, then at least let's add at least a special status message
                future = setStepsToCancelled(job, future);

              State oldState = job.getStatus().getState();
              if (oldState != newJobState && !oldState.isFinal())
                setStateFromSfnEvent(job.getStatus(), newJobState);

              statusUpdate = future
                  .compose(v -> {
                    //Concurrent step updates may have overwritten each other's count
                    job.recountSucceededSteps();
                    return job.storeStatus(oldState);
                  })
                  .map(job)
                  .recover(t -> JobConfigClient.isStateConflict(t) ? retryStoringStateFromSfnEvent(jobId, newJobState, job.getStatus())
                      : Future.failedFuture(t));
            }

            return notifyFinalizationObserversAfterStatusUpdate(statusUpdate);
          })
          .onFailure(t -> logger.error("[{}] Error updating the state of the job after receiving an event from its state machine:", jobId, t));
    return Future.succeededFuture();
  }

  /**
   * Sets the state that was received from the job's state machine on the reloaded job, after the job's state was changed concurrently
   * (e.g., by a step update).
   *
   * @param statusOfEvent The status of the job instance that handled the event. For a FAILED state, its error details are applied to
   *  the reloaded job where that has none.
   * @return The reloaded job as it is stored after the retry
   */
  private static Future<Job> retryStoringStateFromSfnEvent(String jobId, State newJobState, RuntimeInfo statusOfEvent) {
    return loadJob(jobId).compose(job -> {
      State currentState = job.getStatus().getState();
      if (currentState == newJobState || !isValidStateFromSfnEvent(currentState, newJobState)) {
        logger.info("[{}] Not setting the job's state to {} after receiving an event from its state machine, because it was set to {} "
            + "concurrently.", jobId, newJobState, currentState);
        return Future.succeededFuture(job);
      }
      logger.info("[{}] The job's state was set to {} concurrently. Retrying to set it to {} after receiving an event from its state "
          + "machine ...", jobId, currentState, newJobState);
      setStateFromSfnEvent(job.getStatus(), newJobState);
      if (newJobState == FAILED)
        applyErrorDetailsIfMissing(job.getStatus(), statusOfEvent);
      job.recountSucceededSteps();
      return job.storeStatus(currentState).map(job);
    });
  }

  /**
   * Sets the state that was received from the job's state machine.
   * An execution that was stopped outside the job service (e.g., in the AWS console) reports ABORTED for a job that was not cancelled
   * through the service. Such a job goes through CANCELLING first, as it would with {@link Job#cancel()}.
   */
  private static void setStateFromSfnEvent(RuntimeInfo status, State newJobState) {
    if (newJobState == CANCELLED && status.getState().isValidSuccessor(CANCELLING))
      status.setState(CANCELLING);
    status.setState(newJobState);
  }

  /**
   * @return Whether {@link #setStateFromSfnEvent(RuntimeInfo, State)} can set the specified new state for a job in the current state
   */
  private static boolean isValidStateFromSfnEvent(State currentState, State newJobState) {
    return currentState.isValidSuccessor(newJobState) || newJobState == CANCELLED && currentState.isValidSuccessor(CANCELLING);
  }

  private static void applyErrorDetailsIfMissing(RuntimeInfo target, RuntimeInfo source) {
    if (target.getErrorMessage() == null)
      target.setErrorMessage(source.getErrorMessage());
    if (target.getErrorCause() == null)
      target.setErrorCause(source.getErrorCause());
    if (target.getErrorCode() == null)
      target.setErrorCode(source.getErrorCode());
  }

  private static boolean isNativeEmrServiceError(JsonObject detail) {
    String cause = detail.getString("cause");
    if (cause == null || cause.isBlank())
      return false;
    return cause.contains("AWSEMRServerless");
  }

  private static boolean isEmrCancelledManually(JsonObject detail) {
    String cause = detail.getString("cause");
    if (cause == null || cause.isBlank())
      return false;

    try {
      JsonObject causeJson = new JsonObject(cause);
      String emrState = causeJson.getString("State");
      String jobRunName = causeJson.getString("JobRunName");

      return "CANCELLED".equals(emrState) && jobRunName != null && !jobRunName.isBlank();
    }
    catch (Exception e) {
      return false;
    }
  }

  private static Future<Void> setStepsToCancelled(Job job, Future<Void> future) {
    //Set all PENDING steps to CANCELLED
    future = future.compose(v -> cancelSteps(job, PENDING));
    //Set all RESUMING steps to CANCELLED
    future = future.compose(v -> cancelSteps(job, RESUMING));
    return future;
  }

  private static Future<Void> failCausingStep(Job job, String errCausePrefixText, Future<Void> future, String executionArn) {
    return failCausingStep(job, errCausePrefixText, future, executionArn, false);
  }

  private static Future<Void> failCausingStep(Job job, String errCausePrefixText, Future<Void> future, String executionArn,
      boolean useSfnFailureDetails) {
    //Find the causing step within the SFN ...
    future = future.compose(v -> SFNInspector.findCausingStepFailureInHistory(executionArn))
        .compose(failureInfo -> {
          String causingStepId = failureInfo.stepId();
          if (useSfnFailureDetails)
            applyFailureInformationIfMissing(job.getStatus(), failureInfo);
          //Patch the error cause on the *job* status
          patchErrorCause(job.getStatus(), errCausePrefixText == null ? null :  errCausePrefixText + " \"" + causingStepId + "\"");
          Step causingStep = job.getStepById(causingStepId);
          if (causingStep == null)
            return Future.failedFuture(new NullPointerException("No step with ID \"" + causingStepId + "\" was found in job \"" +  job.getId() + "\"."));
          boolean failureInformationChanged = useSfnFailureDetails && applyFailureInformationIfMissing(causingStep.getStatus(), failureInfo);
          //... and reflect that failure in the local job's step
          return failStep(job, causingStep, errCausePrefixText, failureInformationChanged);
        })
        //Set all RUNNING steps to CANCELLED, because the steps themselves might not have been informed
        .compose(v -> cancelSteps(job, RUNNING));
    return future;
  }

  private static Future<Void> cancelSteps(Job job, State currentState) {
    return Future.all(job.getSteps().stepStream().filter(step -> step.getStatus().getState() == currentState).map(step -> {
      step.getStatus().setState(CANCELLING);
      step.getStatus().setState(CANCELLED);
      return job.storeUpdatedStep(step);
    }).toList()).recover(t -> Future.succeededFuture()).mapEmpty();
  }

  private static Future<Void> failStep(Job job, Step step, String errCausePrefixText) {
    return failStep(job, step, errCausePrefixText, false);
  }

  private static Future<Void> failStep(Job job, Step step, String errCausePrefixText, boolean errorInformationChanged) {
    //Patch the error cause on the *step* status
    patchErrorCause(step.getStatus(), errCausePrefixText);

    if (step.getStatus().getState().isFinal())
      if (errCausePrefixText == null && !errorInformationChanged)
        return Future.succeededFuture();
      else
        return job.storeUpdatedStep(step);

    logger.info("[{}] Fail step {}" + (errCausePrefixText != null ? " : " + errCausePrefixText : ""), job.getId(), step.getId(), errCausePrefixText);

    step.getStatus().setState(FAILED);
    return job.storeUpdatedStep(step);
  }

  /**
   * Adds some error causing prefix-text to the existing error text of the job if there is some already.
   * (Ensures not to masquerade an existing error text)
   * @param status
   * @param errCausePrefixText
   */
  private static void patchErrorCause(RuntimeInfo status, String errCausePrefixText) {
    if (errCausePrefixText != null) {
      String existingErrCause = status.getErrorCause();
      status.setErrorCause(existingErrCause != null ? errCausePrefixText + ": " + existingErrCause : errCausePrefixText);
    }
  }

  static boolean applyFailureInformationIfMissing(RuntimeInfo target, SFNInspector.StepFailureInfo failureInfo) {
    boolean changed = false;
    //The cause of a failed startJobRun.sync task is the EMR job run, which tells why it failed
    EmrJobRunFailure emrFailure = EmrJobRunFailure.fromSfnCause(failureInfo.cause());
    String errorMessage = emrFailure != null ? emrFailure.errorMessage() : failureInfo.error();
    if ((target.getErrorMessage() == null || target.getErrorMessage().isBlank())
        && errorMessage != null && !errorMessage.isBlank()) {
      target.setErrorMessage(errorMessage);
      changed = true;
    }

    if (target.getErrorCause() == null || target.getErrorCause().isBlank()) {
      String cause;
      if (emrFailure != null && emrFailure.stateDetails() != null && !emrFailure.stateDetails().isBlank())
        cause = ErrorCauseResolver.truncate(emrFailure.stateDetails());
      else {
        String codedCause = ErrorCauseResolver.extractCodedMessage(failureInfo.cause());
        cause = codedCause != null ? codedCause : ErrorCauseResolver.truncate(failureInfo.cause());
      }
      if (cause != null && !cause.isBlank()) {
        target.setErrorCause(cause);
        changed = true;
      }
    }

    //The latest EMR job run failure decides, in addition to the reset of the flag on a resume (see Job.resume)
    if (emrFailure != null && target.isFailedRetryable() != emrFailure.isTransient()) {
      target.setFailedRetryable(emrFailure.isTransient());
      changed = true;
    }
    return changed;
  }

  /**
   * @param statusUpdate Provides the job as it is stored after the status update. That is not necessarily the instance that was
   *  updated, e.g., if the update was retried on the reloaded job.
   */
  static Future<Void> notifyFinalizationObserversAfterStatusUpdate(Future<Job> statusUpdate) {
    return statusUpdate
        .onSuccess(job -> {
          //Call finalize observers after all statuses have been updated
          if (job.getStatus().getState().isFinal())
            JobService.callFinalizeObservers(job);
        })
        .mapEmpty();
  }

  /**
   * {
   *   "version": "0",
   *   "id": "00df3ec6-5da1-36e6-ab71-20f0de68f8a0",
   *   "detail-type": "EMR Serverless Job Run State Change",
   *   "source": "aws.emr-serverless",
   *   "account": "123456789012",
   *   "time": "2022-05-31T21:07:42Z",
   *   "region": "us-east-1",
   *   "resources": [],
   *   "detail": {
   *     "jobRunId": "00f1cbn5g4bb0c01",
   *     "jobRunName": "emr-job-run-name"
   *     "applicationId": "00f1982r1uukb925",
   *     "arn": "arn:aws:emr-serverless:us-east-1:123456789012:/applications/00f1982r1uukb925/jobruns/00f1cbn5g4bb0c01",
   *     "releaseLabel": "emr-6.6.0",
   *     "state": "RUNNING",
   *     "previousState": "SCHEDULED",
   *     "createdBy": "arn:aws:sts::123456789012:assumed-role/TestRole-402dcef3ad14993c15d28263f64381e4cda34775/6622b6233b6d42f59c25dd2637346242",
   *     "updatedAt": "2022-05-31T21:07:42.299487Z",
   *     "createdAt": "2022-05-31T21:07:25.325900Z"
   *   }
   * }
   */
  private void processEmrJobStateChangeEvent(JsonObject event) {
    String emrApplicationId = event.getJsonObject("detail").getString("applicationId");
    String emrJobName = event.getJsonObject("detail").getString("jobRunName");
    String emrJobRunId = event.getJsonObject("detail").getString("jobRunId");
    String emrJobStatus = event.getJsonObject("detail").getString("state");
    String globalStepId = globalStepIdFromEmrJobName(emrJobName);

    if (globalStepId != null) {
      String[] globalStepIdParts = globalStepId.split("\\.");

      if (globalStepIdParts.length != 2) {
        logger.error("The emrJobRunName does not have a valid globalStepId EMR job name was: {}", emrJobName);
        return;
      }

      String jobId = globalStepIdParts[0];
      String stepId = globalStepIdParts[1];

      loadJob(jobId)
          .compose(job -> updateStepFromEmrJobRun(job, stepId, emrJobName, emrJobRunId, emrJobStatus,
              status -> populateEmrErrorInformation(emrApplicationId, emrJobName, emrJobRunId, status)))
          .onFailure(t -> logger.error("[{}] Error updating status information for step.", globalStepId, t));
    }
    else
      logger.error("The EMR job {} - {} is not associated with a step", emrJobName, emrJobRunId);
  }

  /**
   * Updates the step of an EMR job run with the state of the job run.
   * An EMR job run that was not started by the job's state machine, e.g., one that was cloned in the EMR Serverless console
   * (name {@code step:<jobId>.<stepId>-clone}), names a step that is not part of the job. Its state is ignored.
   *
   * @param withFailureInformation Adds the error information of a failed job run to the step's status
   */
  static Future<Void> updateStepFromEmrJobRun(Job job, String stepId, String emrJobName, String emrJobRunId, String emrJobStatus,
      Function<RuntimeInfo, Future<RuntimeInfo>> withFailureInformation) {
    if (job.getStepById(stepId) == null) {
      logger.warn("[{}] Ignoring the state {} of EMR job run {} ({}), as the job has no step {}.", job.getId(), emrJobStatus,
          emrJobRunId, emrJobName, stepId);
      return Future.succeededFuture();
    }

    State newStepState = switch (emrJobStatus) {
      case "RUNNING" -> RUNNING;
      case "SUCCESS" -> SUCCEEDED;
      case "CANCELLING" -> CANCELLING;
      case "CANCELLED" -> CANCELLED;
      case "FAILED" -> FAILED;
      default -> null;
    };

    RuntimeInfo status = new RuntimeInfo().withState(newStepState);
    Future<RuntimeInfo> statusFuture = newStepState == FAILED ? withFailureInformation.apply(status) : Future.succeededFuture(status);
    return statusFuture.compose(resolvedStatus -> job.updateStepStatus(stepId, resolvedStatus, false));
  }

  private Future<RuntimeInfo> populateEmrErrorInformation(String emrApplicationId, String emrJobName, String emrJobRunId, RuntimeInfo status) {
    status.setErrorMessage(EmrJobRunFailure.errorMessage(emrJobName, emrJobRunId));
    return Core.vertx.<String>executeBlocking(() -> {
          JobRun jobRun = emrServerlessClient().getJobRun(GetJobRunRequest.builder()
              .applicationId(emrApplicationId)
              .jobRunId(emrJobRunId)
              .build()).jobRun();
          return jobRun.stateDetails();
        })
        .recover(t -> {
          logger.warn("Could not load EMR state details for application {} and job run {}.", emrApplicationId, emrJobRunId, t);
          return Future.succeededFuture((String) null);
        })
        .map(stateDetails -> applyEmrStateDetails(status, stateDetails));
  }

  /**
   * Applies the state details of a failed EMR job run to the status of its step.
   *
   * @param status The status of the step
   * @param stateDetails The state details of the job run, or null if they could not be loaded
   * @return The status, with the state details as error cause, which is retryable if the job run failed for a transient reason
   */
  static RuntimeInfo applyEmrStateDetails(RuntimeInfo status, String stateDetails) {
    status.setErrorCause(stateDetails);
    status.setFailedRetryable(EmrJobRunFailure.isTransient(stateDetails));
    return status;
  }

  private Step getStepFromBody(RoutingContext context) throws HttpException {
    return deserializeFromBody(context, Step.class);
  }

  private SchedulerStatePatch getStateRequestFromBody(RoutingContext context) throws HttpException {
    return deserializeFromBody(context, SchedulerStatePatch.class);
  }

  private <T extends XyzSerializable> T deserializeFromBody(RoutingContext context, Class<T> type) throws HttpException {
    try {
      return XyzSerializable.deserialize(context.body().asString(), type);
    }
    catch (JsonProcessingException e) {
      throw new HttpException(BAD_REQUEST, "Error parsing request body", e);
    }
  }

  private static String stepId(RoutingContext context) {
    return context.pathParam("stepId");
  }

  private void putSchedulerState(RoutingContext context) throws HttpException {
    String body = context.body().asString();
    if (body == null)
      throw new HttpException(BAD_REQUEST, "Request body must be a JSON object.");

    SchedulerStatePatch request = getStateRequestFromBody(context);
    boolean changeApplied = JobExecutor.applySchedulerState(request);

    if (!changeApplied)
      throw new HttpException(BAD_REQUEST,
          "Nothing to update. Provide 'state', 'singleJobAllowedPoliciesEnabled', 'singleJobPerResourceEnabled' and/or "
              + "'versionAwareConflictCheckEnabled'.");

    JobExecutor.loadSchedulerState()
        .onSuccess(state -> sendResponse(context, OK, state))
        .onFailure(t -> sendErrorResponse(context, t));
  }

  private void getSchedulerState(RoutingContext context) {
    JobExecutor.loadSchedulerState()
        .onSuccess(state -> sendResponse(context, OK, state))
        .onFailure(t -> sendErrorResponse(context, t));
  }
}

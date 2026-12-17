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

import static com.here.xyz.jobs.RuntimeInfo.State.FAILED;
import static com.here.xyz.jobs.RuntimeInfo.State.NOT_READY;
import static com.here.xyz.jobs.RuntimeInfo.State.RUNNING;
import static com.here.xyz.jobs.RuntimeStatus.Action.START;
import static com.here.xyz.jobs.service.JobApiBase.ApiParam.Path.SPACE_ID;
import static com.here.xyz.jobs.service.JobApiBase.ApiParam.getPathParam;
import static com.here.xyz.jobs.steps.Step.InputSet.DEFAULT_SET_NAME;
import static io.netty.handler.codec.http.HttpResponseStatus.ACCEPTED;
import static io.netty.handler.codec.http.HttpResponseStatus.BAD_REQUEST;
import static io.netty.handler.codec.http.HttpResponseStatus.CREATED;
import static io.netty.handler.codec.http.HttpResponseStatus.OK;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.exc.InvalidTypeIdException;
import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.RuntimeStatus;
import com.here.xyz.jobs.datasets.DatasetDescription;
import com.here.xyz.jobs.steps.JobCompiler.CompilationError;
import com.here.xyz.jobs.steps.inputs.Input;
import com.here.xyz.jobs.steps.inputs.InputsFromJob;
import com.here.xyz.jobs.steps.inputs.InputsFromS3;
import com.here.xyz.jobs.steps.inputs.InputsFromS3.BucketAccessDeniedException;
import com.here.xyz.jobs.steps.inputs.InputsFromS3.IncompleteLocationException;
import com.here.xyz.jobs.steps.inputs.InputsFromS3.NoInputsFoundException;
import com.here.xyz.jobs.steps.inputs.InputsFromS3.ReservedBucketException;
import com.here.xyz.jobs.steps.inputs.ModelBasedInput;
import com.here.xyz.jobs.steps.inputs.UploadUrl;
import com.here.xyz.jobs.steps.outputs.Output;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import com.here.xyz.util.service.Core;
import com.here.xyz.util.service.HttpException;
import com.here.xyz.util.service.errors.DetailedHttpException;
import io.vertx.core.Future;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.openapi.router.RouterBuilder;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class JobApi extends JobApiBase {
  protected static final Logger logger = LogManager.getLogger();

  protected JobApi() {}

  public JobApi(RouterBuilder rb) {
    initApi(rb);
  }

  protected void initApi(RouterBuilder rb) {
    rb.getRoute("postJob").setDoValidation(false).addHandler(handleErrors(this::postJob));
    rb.getRoute("getJobs").setDoValidation(false).addHandler(handleErrors(this::getJobs));
    rb.getRoute("getJob").setDoValidation(false).addHandler(handleErrors(this::getJob));
    rb.getRoute("deleteJob").setDoValidation(false).addHandler(handleErrors(this::deleteJob));
    rb.getRoute("postJobInputs").setDoValidation(false).addHandler(handleErrors(this::postJobInput));
    // has also deprecated flat mode
    rb.getRoute("getJobInputPayloadsPreview").setDoValidation(false).addHandler(handleErrors(this::getJobInputPayloadsPreview));
    rb.getRoute("postNamedJobInputs").setDoValidation(false).addHandler(handleErrors(this::postJobInput));
    rb.getRoute("getJobInputGroupPayloadsPreview").setDoValidation(false).addHandler(handleErrors(this::getJobInputGroupPayloadsPreview));
    // has also deprecated flat mode
    rb.getRoute("getJobOutputPayloadsPreview").setDoValidation(false).addHandler(handleErrors(this::getJobOutputPayloadsPreview));
    rb.getRoute("getJobOutputGroupPayloadsPreview").setDoValidation(false).addHandler(handleErrors(this::getJobOutputGroupPayloadsPreview));
    rb.getRoute("getJobPaginatedOutputs").setDoValidation(false).addHandler(handleErrors(this::getJobPaginatedOutputs));
    rb.getRoute("getJobPaginatedInputs").setDoValidation(false).addHandler(handleErrors(this::getJobPaginatedInputs));
    rb.getRoute("patchJobStatus").setDoValidation(false).addHandler(handleErrors(this::patchJobStatus));
    rb.getRoute("getJobStatus").setDoValidation(false).addHandler(handleErrors(this::getJobStatus));
  }

  protected void postJob(final RoutingContext context) throws HttpException {
    createNewJob(context, getJobFromBody(context));
  }

  protected Future<Job> createNewJob(RoutingContext context, Job job) {
    logger.info(getMarker(context), "Received job creation request: {} alongside the following inputs: {}"
            , job.serialize(true), XyzSerializable.serialize(job.getInputs(), true));
    return job.create().submit()
        .compose(v -> applyInputReferences(job))
        .map(res -> job)
        .recover(t -> Future.failedFuture(normalizeJobCreationError(t, job.getId())))
        .onSuccess(res -> {
          sendResponse(context, CREATED.code(), res);
          logger.info(getMarker(context), "Job was created successfully: {}", job.serialize(true));
        })
        .onFailure(err -> sendErrorResponse(context, err));
  }

  protected Throwable normalizeJobCreationError(Throwable error, String jobId) {
    final Throwable rootCause = rootCause(error);
    final Map<String, Object> errorDetails = Map.of("jobId", jobId);

    Throwable locationError = normalizeInputLocationError(error, errorDetails);
    if (locationError != null)
      return locationError;

    if (isBucketAccessDenied(error))
      return new DetailedHttpException("E319011", null, errorDetails, error);

    NoInputsFoundException noInputsFound = findCause(error, NoInputsFoundException.class);
    if (noInputsFound != null)
      return new DetailedHttpException("E319012", Map.of("s3Uri", noInputsFound.s3Uri.toString()), errorDetails, error);

    if (error instanceof CompilationError)
      return new DetailedHttpException("E319002", placeholdersFor(error), errorDetails, error);

    if (error instanceof ValidationException)
      return new DetailedHttpException("E319003", placeholdersFor(error), errorDetails, error);

    if (rootCause instanceof ClassCastException)
      return new DetailedHttpException("E319003", placeholdersFor(rootCause), errorDetails, rootCause);

    if (error instanceof IllegalArgumentException || error instanceof IllegalStateException)
      return new HttpException(BAD_REQUEST, error.getMessage(), error, errorDetails);

    return error;
  }

  private static Throwable rootCause(Throwable error) {
    Throwable current = error;
    while (current.getCause() != null && current.getCause() != current)
      current = current.getCause();
    return current;
  }

  private static boolean isBucketAccessDenied(Throwable error) {
    return findCause(error, BucketAccessDeniedException.class) != null;
  }

  private static <T extends Throwable> T findCause(Throwable error, Class<T> causeType) {
    for (Throwable current = error; current != null; current = current.getCause())
      if (causeType.isInstance(current))
        return causeType.cast(current);
    return null;
  }

  protected Throwable normalizeInputRegistrationError(Throwable error, String jobId) {
    Throwable locationError = normalizeInputLocationError(error, Map.of("jobId", jobId));
    if (locationError != null)
      return locationError;
    if (isBucketAccessDenied(error))
      return new DetailedHttpException("E319011", null, Map.of("jobId", jobId), error);
    return error;
  }

  /**
   * @return the error response for an S3 location that may not be listed for the job's owner, or null if the error is a different one
   */
  private static Throwable normalizeInputLocationError(Throwable error, Map<String, Object> errorDetails) {
    IncompleteLocationException incompleteLocation = findCause(error, IncompleteLocationException.class);
    if (incompleteLocation != null)
      return new DetailedHttpException("E319013", null, errorDetails, incompleteLocation);
    ReservedBucketException reservedBucket = findCause(error, ReservedBucketException.class);
    if (reservedBucket != null)
      return new DetailedHttpException("E319014", null, errorDetails, reservedBucket);
    return null;
  }

  private static Map<String, String> placeholdersFor(Throwable error) {
    Map<String, String> placeholders = new HashMap<>();
    if (error != null && error.getMessage() != null)
      placeholders.put("cause", error.getMessage());
    return placeholders;
  }

  protected Future<Void> applyInputReferences(Job job) {
    if (job.getInputs() == null)
      return Future.succeededFuture();

    if (!job.getInputs().values().stream().allMatch(input -> input instanceof InputsFromS3))
      return Future.failedFuture("Only inputs of type " + InputsFromS3.class.getSimpleName() + " are supported as inline inputs.");

    /*
    Check the location, the bucket access and that the prefix is not empty with a single request per input set, so that an incomplete
    location is still answered with E319013, a reserved bucket with E319014, a denied access with E319011 and a prefix without files with
    E319012. Otherwise, the job would wait in state NOT_READY for inputs that never get registered.
     */
    return Future.all(job.getInputs().values().stream()
            .map(input -> Core.vertx.executeBlocking(() -> {
              ((InputsFromS3) input).checkAccessAndPresence();
              return null;
            }, false))
            .toList())
        /*
        Return without waiting for the input scanning to complete.
        The job will stay in state NOT_READY for some time but will proceed automatically afterwards.
         */
        .onSuccess(v -> scanInputs(job))
        .mapEmpty();
  }

  /**
   * Scans the inputs *asynchronously* but fails the job if something goes wrong (User can check the status).
   * Submits the job once all input sets are scanned.
   */
  private void scanInputs(Job job) {
    Future.all(job.getInputs().entrySet().stream()
        .map(inputSet -> registerInput(job, (InputsFromS3) inputSet.getValue(), inputSet.getKey()))
        .toList())
        .onFailure(t -> {
          logger.error("[{}] Error while scanning inputs for job.", job.getId(), t);
          job.getStatus()
              .withState(FAILED)
              .withErrorMessage("Error while scanning inputs.")
              //The message of a denied bucket access names the service's IAM principal, so it is not passed to the user
              .withErrorCause(normalizeInputRegistrationError(t, job.getId()).getMessage());
          job.store();
        })
        .compose(v -> job.submit());
  }

  protected void getJobs(final RoutingContext context) {
    getJobs(context, false);
  }

  protected void getJob(final RoutingContext context) {
    loadJob(context, jobId(context))
        .onSuccess(res -> sendResponse(context, OK.code(), res))
        .onFailure(err -> sendErrorResponse(context, err));

  }

  protected void deleteJob(final RoutingContext context) {
    String jobId = jobId(context);
    loadJob(context, jobId)
        .compose(job -> Job.delete(jobId).map(job))
        .onSuccess(res -> sendResponse(context, OK.code(), res))
        .onFailure(err -> sendErrorResponse(context, err));
  }

  protected void postJobInput(final RoutingContext context) throws HttpException {
    String jobId = jobId(context);
    Input input = getJobInputFromBody(context);
    String inputSetName = retrieveSetName(context);

    Future<Input> inputCreatedFuture = loadJob(context, jobId).compose(job -> registerInput(context, job, input, inputSetName));

    inputCreatedFuture
        .recover(t -> Future.failedFuture(normalizeInputRegistrationError(t, jobId)))
        .onSuccess(res -> sendResponse(context, CREATED.code(), res))
        .onFailure(err -> sendErrorResponse(context, err));
  }

  private Future<Input> registerInput(RoutingContext context, Job job, Input input, String inputSetName) {
    if (input instanceof UploadUrl uploadUrl)
      return registerInput(job, inputSetName, uploadUrl);

    if (input instanceof InputsFromS3 s3Inputs)
      return registerInput(job, s3Inputs, inputSetName);

    if (input instanceof ModelBasedInput modelBasedInput)
      return registerPipelineInput(context, job, modelBasedInput);

    if (input instanceof InputsFromJob inputsReference)
      return registerInput(context, job, inputsReference);

    throw new NotImplementedException("Input type " + input.getClass().getSimpleName() + " is not supported.");
  }

  private static Future<Input> registerInput(Job job, String inputSetName, UploadUrl uploadUrl) {
    return job.getStatus().getState() == NOT_READY
        ? Future.succeededFuture(job.createUploadUrl(uploadUrl.isCompressed(), inputSetName))
        : Future.failedFuture(new DetailedHttpException("E319004"));
  }

  private Future<Input> registerInput(RoutingContext context, Job job, InputsFromJob inputsReference) {
    //NOTE: Both jobs have to be loaded to authorize the user for both ones
    return loadJob(context, inputsReference.getJobId()).compose(referencedJob -> {
      try {
        if (!Objects.equals(referencedJob.getOwner(), job.getOwner()))
          return Future.failedFuture(new DetailedHttpException("E319008", Map.of("referencedJob", inputsReference.getJobId(), "referencingJob", job.getId())));

        inputsReference.dereference(job.getId());
        return Future.succeededFuture();
      }
      catch (Exception e) {
        return Future.failedFuture(e);
      }
    });
  }

  private static Future<Input> registerPipelineInput(RoutingContext context, Job job, ModelBasedInput modelBasedInput) {
    if (!job.isPipeline())
      return Future.failedFuture(new DetailedHttpException("E319005", Map.of("allowedType", UploadUrl.class.getSimpleName())));
    else if (job.getStatus().getState() != RUNNING)
      return Future.failedFuture(new DetailedHttpException("E319006"));
    else if (context.request().bytesRead() > 256 * 1024)
      return Future.failedFuture(new DetailedHttpException("E319007"));
    else
      return job.consumeInput(modelBasedInput).mapEmpty();
  }

  private static Future<Input> registerInput(Job job, InputsFromS3 s3Inputs, String inputSetName) {
    if (job.getStatus().getState() != NOT_READY)
      return Future.failedFuture(new DetailedHttpException("E319004"));
    //Listing the prefix takes one S3 request per 1000 objects, so it runs on a worker thread and the returned future completes afterwards
    return Core.vertx.executeBlocking(() -> {
      s3Inputs.dereference(job.getId(), inputSetName);
      return null;
    }, false);
  }

  protected void getJobInputPayloadsPreview(final RoutingContext context) {
    final boolean paginatedMode = isPaginatedRequest(context);

    if (paginatedMode) {
      loadJob(context, jobId(context))
          .compose(Job::composeInputsPreview)
          .onSuccess(summary -> sendResponse(context, OK.code(), summary))
          .onFailure(err -> sendErrorResponse(context, err));
    } else {
      final String name = retrieveSetName(context);
      loadJob(context, jobId(context))
          .compose(job -> job.loadInputs(name)
          .onSuccess(items -> sendResponse(context, OK.code(), items, new TypeReference<List<Input>>() {
          }))
          .onFailure(err -> sendErrorResponse(context, err)));
    }
  }

  protected void getJobInputGroupPayloadsPreview(final RoutingContext context) {
      String group = retrieveSetGroup(context);
      loadJob(context, jobId(context))
          .compose(job -> job.composeInputGroupPreview(group))
          .onSuccess(summary -> sendResponse(context, OK.code(), summary))
          .onFailure(err -> sendErrorResponse(context, err));
  }

  protected void getJobOutputPayloadsPreview(final RoutingContext context) {
    final boolean paginatedMode = isPaginatedRequest(context);

    if (paginatedMode) {
      loadJob(context, jobId(context))
          .compose(Job::composeOutputsPreview)
          .onSuccess(summary -> sendResponse(context, OK.code(), summary))
          .onFailure(err -> sendErrorResponse(context, err));
    } else {
      loadJob(context, jobId(context))
          .compose(Job::loadOutputs)
          .onSuccess(res -> sendResponse(context, OK.code(), res, new TypeReference<List<Output>>() {}))
          .onFailure(err -> sendErrorResponse(context, err));
    }
  }

  protected void getJobOutputGroupPayloadsPreview(final RoutingContext context) {
    final String group = Objects.requireNonNull(retrieveSetGroup(context));
    loadJob(context, jobId(context))
        .compose(job -> job.composeOutputGroupPreview(group))
        .onSuccess(summary -> sendResponse(context, OK.code(), summary))
        .onFailure(err -> sendErrorResponse(context, err));
  }

  protected void getJobPaginatedOutputs(final RoutingContext context) {
    final String group = Objects.requireNonNull(retrieveSetGroup(context));
    final String name = Objects.requireNonNull(retrieveSetName(context));
    loadJob(context, jobId(context))
        .compose(job -> job.loadOutputs(name, group, limit(context), pageToken(context)))
        .onSuccess(res -> sendResponse(context, OK.code(), res))
        .onFailure(err -> sendErrorResponse(context, err));
  }

  protected void getJobPaginatedInputs(final RoutingContext context) {
    final String group = Objects.requireNonNull(retrieveSetGroup(context));
    final String name = Objects.requireNonNull(retrieveSetName(context));
    loadJob(context, jobId(context))
        .compose(job -> job.loadInputs(name, group, limit(context), pageToken(context))
        .onSuccess(res -> sendResponse(context, OK.code(), res))
        .onFailure(err -> sendErrorResponse(context, err)));
  }

  protected void patchJobStatus(final RoutingContext context) throws HttpException {
    RuntimeStatus status = getStatusFromBody(context);
    loadJob(context, jobId(context))
        .compose(job -> tryExecuteAction(context, status, job))
        .onSuccess(patchedStatus -> sendResponse(context, ACCEPTED.code(), patchedStatus))
        .onFailure(err -> sendErrorResponse(context, err));
  }

  protected void getJobStatus(final RoutingContext context) {
    loadJob(context, jobId(context))
        .onSuccess(res -> sendResponse(context, OK.code(), res.getStatus()))
        .onFailure(err -> sendErrorResponse(context, err));
  }

  protected Job getJobFromBody(RoutingContext context) throws HttpException {
    try {
      Job job = XyzSerializable.deserialize(context.body().asString(), Job.class);

      String spaceId = getPathParam(context, SPACE_ID);

      if (spaceId != null && job.getSource() instanceof DatasetDescription.Space space)
        space.setId(spaceId);

      return job;
    }
    catch (JsonProcessingException e) {
      //TODO: Decide if we want to forward the cause to the user.
      //TODO: We should generally try to "unpack" the JsonProcessingException and see if the cause is a "user facing" exception. See: Api#sendErrorResponse(RoutingContext, Throwable)
      //e.g. an invalid versionRef(4,2) will end up here - without any indication for the user at the end
      throw new DetailedHttpException("E319001", e);
    }
  }

  protected Future<Job> loadJob(RoutingContext context, String jobId) {
    return Job.load(jobId)
        .compose(job -> {
          if (job == null)
            return Future.failedFuture(new DetailedHttpException("E319009", Map.of("jobId", jobId)));
          return authorizeAccess(context, job).map(job);
        });
  }

  protected Future<Void> authorizeAccess(RoutingContext context, Job job) {
    return Future.succeededFuture();
  }

  protected String retrieveSetName(RoutingContext context) {
    String setName = context.pathParam("name");
    if (setName == null) {
      setName = context.pathParam("setName");
    }
    return setName == null ? DEFAULT_SET_NAME : setName;
  }

  protected String retrieveSetGroup(RoutingContext context) {
    return context.pathParam("group");
  }

  protected Input getJobInputFromBody(RoutingContext context) throws HttpException {
    try {
      try {
        return XyzSerializable.deserialize(context.body().asString(), Input.class);
      }
      catch (InvalidTypeIdException e) {
        Map<String, Object> jsonInput = XyzSerializable.deserialize(context.body().asString(), Map.class);
        throw new DetailedHttpException("E319010", Map.of("jsonType", jsonInput.get("type").toString(), "expectedType", Job.class.getSimpleName()), e);
      }
    }
    catch (JsonProcessingException e) {
      throw new DetailedHttpException("E319001", e);
    }
  }

  protected RuntimeStatus getStatusFromBody(RoutingContext context) throws HttpException {
    try {
      return XyzSerializable.deserialize(context.body().asString(), RuntimeStatus.class);
    }
    catch (JsonProcessingException e) {
      throw new DetailedHttpException("E319001", e);
    }
  }

  protected Future<RuntimeStatus> tryExecuteAction(RoutingContext context, RuntimeStatus status, Job job) {
    job.getStatus().setDesiredAction(status.getDesiredAction());
    return (switch (status.getDesiredAction()) {
      case START -> job.submit();
      case CANCEL -> job.cancel();
      case RESUME -> job.resume();
    })
        .onSuccess(actionExecuted -> {
          //A START of a job that was submitted already (e.g., by a concurrent request) did nothing, so nothing must be stored
          if (actionExecuted || status.getDesiredAction() == START && job.getStatus().getState() == NOT_READY) {
            job.getStatus().setDesiredAction(null);
            //Do not overwrite a state that was changed concurrently (e.g., by a step update)
            job.storeStatus(job.getStatus().getState())
                .onFailure(t -> logger.warn("[{}] Could not clear the desired action {} of the job. Was its state changed concurrently?",
                    job.getId(), status.getDesiredAction(), t));
          }
        })
        .map(res -> job.getStatus());
  }
}

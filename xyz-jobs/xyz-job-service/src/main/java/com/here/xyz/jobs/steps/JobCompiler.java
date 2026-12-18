/*
 * Copyright (C) 2017-2025 HERE Europe B.V.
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

package com.here.xyz.jobs.steps;

import com.here.xyz.XyzSerializable;
import com.here.xyz.XyzSerializable.Static;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.datasets.DatasetDescription;
import com.here.xyz.jobs.datasets.PinRecord;
import com.here.xyz.jobs.steps.compiler.ExportToFiles;
import com.here.xyz.jobs.steps.compiler.ExportToFilesAndImport;
import com.here.xyz.jobs.steps.compiler.ImportFromFiles;
import com.here.xyz.jobs.steps.compiler.JobCompilationInterceptor;
import com.here.xyz.jobs.steps.compiler.SpaceCopy;
import com.here.xyz.jobs.steps.compiler.maintenance.RunSpaceMaintenance;
import com.here.xyz.util.Async;
import io.vertx.core.Future;
import java.lang.reflect.InvocationTargetException;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class JobCompiler {

  private static final Logger logger = LogManager.getLogger();
  private static Set<Class<? extends JobCompilationInterceptor>> interceptors = ConcurrentHashMap.newKeySet();
  private static final Async ASYNC = new Async(10, JobCompiler.class);

  static {
    registerCompilationInterceptor(ImportFromFiles.class);
    registerCompilationInterceptor(ExportToFiles.class);
    registerCompilationInterceptor(ExportToFilesAndImport.class);
    registerCompilationInterceptor(SpaceCopy.class);
    registerCompilationInterceptor(RunSpaceMaintenance.class);
  }

  /**
   * Compiles the steps of the specified job.
   * If the compiler of the job supports to compile it again right before its first start (see
   * {@link JobCompilationInterceptor#supportsReplan()}), the compilation interceptor gets a copy of the job's source in which the
   * version refs are pinned to the versions recorded in the job's pin record. The record is created at the first compilation, so a
   * job that was compiled before without a record is never pinned later. After the compilation, also if it failed, the job's source
   * holds the submitted refs again.
   *
   * @param job The job to be compiled
   * @return The compiled steps of the job
   */
  public Future<StepGraph> compile(Job job) {
    //Not supportsReplan(job): a submission without exactly one matching compiler must fail synchronously, without the start-path warning
    if (job.getPinRecord() == null && (job.getSteps() != null || !findInterceptor(job).supportsReplan()))
      return compileWithInterceptor(job);
    PinRecord pins = job.getPinRecord() != null ? job.getPinRecord() : new PinRecord();
    DatasetDescription submittedSource = job.getSource();
    DatasetDescription pinnedSource = submittedSource == null ? null
        : XyzSerializable.fromMap(submittedSource.toMap(Static.class), submittedSource.getClass());
    return (pinnedSource == null ? Future.<Void>succeededFuture() : pinnedSource.pin(pins))
        .compose(v -> {
          job.setPinRecord(pins);
          job.setSource(pinnedSource);
          return compileWithInterceptor(job);
        })
        .transform(ar -> {
          job.setSource(submittedSource);
          return ar.succeeded() ? Future.succeededFuture(ar.result()) : Future.failedFuture(ar.cause());
        });
  }

  private Future<StepGraph> compileWithInterceptor(Job job) {
    //First identify the correct compilation interceptor
    JobCompilationInterceptor interceptor = findInterceptor(job);

    /*
    NOTE:
    It's necessary to run the compilation on an async pool,
    because some compilation interceptors call step methods that might take some time to be evaluated.
     */
    return ASYNC.run(() -> interceptor.compile(job).enrich(job.getId()))
        .map(graph -> {
          //Pass the info to all steps whether they belong to a "pipeline-job" or not, and whether they were compiled in a replan
          graph.stepStream().forEach(step -> {
            step.withPipeline(job.isPipeline());
            step.setReplan(job.isReplan());
          });
          return graph;
        });
  }

  /**
   * @param job The job to be started
   * @return Whether the compiler of the specified job supports to compile it again right before its first start. If the compiler can
   *  not be determined (e.g., because no or several compilation interceptors are responsible for the job), that is logged and the
   *  result is false, so the job is started without replan.
   */
  public boolean supportsReplan(Job job) {
    try {
      return findInterceptor(job).supportsReplan();
    }
    catch (RuntimeException e) {
      logger.warn("[{}] Could not determine whether the compiler of the job supports a replan. Starting the job without replan.",
          job.getId(), e);
      return false;
    }
  }

  private JobCompilationInterceptor findInterceptor(Job job) {
    List<JobCompilationInterceptor> interceptorCandidates = new LinkedList<>();
    List<CompilationError> errors = new LinkedList<>();
    for (Class<? extends JobCompilationInterceptor> interceptor : interceptors) {
      JobCompilationInterceptor interceptorInstance;
      try {
        interceptorInstance = interceptor.getDeclaredConstructor().newInstance();
        if (interceptorInstance.chooseMe(job))
          interceptorCandidates.add(interceptorInstance);
      }
      catch (NoSuchMethodException | InstantiationException | IllegalAccessException | InvocationTargetException e) {
        errors.add(new CompilationError("Error instantiating compilation interceptor " + interceptor.getSimpleName(), e));
      }
    }

    if (interceptorCandidates.isEmpty())
      throw new CompilationError("Job \"" + job.getId() + "\" is not supported. No according compilation interceptor was found.",
          errors);

    if (interceptorCandidates.size() > 1)
      throw new UnexpectedCompilerError("Job \"" + job.getId() + "\" can not be compiled due to ambiguity. "
          + "Multiple compilation interceptors were found: "
          + interceptorCandidates.stream().map(c -> c.getClass().getSimpleName()).collect(Collectors.joining(", ")));

    return interceptorCandidates.get(0);
  }

  public static JobCompiler getInstance() {
    return new JobCompiler();
  }

  public static void registerCompilationInterceptor(Class<? extends JobCompilationInterceptor> interceptor) {
    interceptors.add(interceptor);
  }

  public static void deregisterCompilationInterceptor(Class<? extends JobCompilationInterceptor> interceptor) {
    interceptors.remove(interceptor);
  }

  public static class UnexpectedCompilerError extends RuntimeException {

    public UnexpectedCompilerError(String message) {
      super(message);
    }

    public UnexpectedCompilerError(String message, Throwable cause) {
      super(message, cause);
    }
  }

  /**
   * An error of a compilation that is expected to go away, e.g., an HTTP 5xx or 429 response of a platform API.
   * In a replan of a job right before its first start, the job stays PENDING and the replan is repeated by the next check of the
   * pending jobs, up to a limit of failures in a row (see {@code MAX_TRANSIENT_REPLAN_FAILURES} of the job service's config).
   * At submit, it fails the submission like any unexpected error.
   */
  public static class TransientCompilationError extends RuntimeException {

    public TransientCompilationError(String message) {
      super(message);
    }

    public TransientCompilationError(String message, Throwable cause) {
      super(message, cause);
    }
  }

  public static class CompilationError extends IllegalArgumentException {
    private List<CompilationError> otherErrors;

    public CompilationError(String message) {
      super(message);
    }

    public CompilationError(String message, Throwable cause) {
      super(message, cause);
    }

    public CompilationError(String message, List<CompilationError> otherErrors) {
      super(message, otherErrors.isEmpty() ? null : otherErrors.get(0));
      this.otherErrors = otherErrors;
    }
  }
}

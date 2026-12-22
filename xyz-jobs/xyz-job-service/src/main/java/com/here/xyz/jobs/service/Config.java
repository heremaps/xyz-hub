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

import com.here.xyz.util.ARN;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class Config extends com.here.xyz.jobs.steps.Config {
  public static Config instance;

  {
    instance = this;
  }

  /**
   * The router builder class names, separated by comma
   */
  public String ROUTER_BUILDER_CLASS_NAMES;

  /**
   * The ARN of the DynamoDB table for jobs
   */
  public String JOBS_DYNAMODB_TABLE_ARN;

  /**
   * ARN of the DynamoDB table for job to resource-key relations.
   */
  public String RESOURCE_KEYS_DYNAMODB_TABLE_ARN;

  /**
   * ARN of the DynamoDB table storing step configs.
   */
  public String STEPS_DYNAMODB_TABLE_ARN;

  /**
   * The ARN of the step lambda being called by the step functions
   */
  public ARN STEP_LAMBDA_ARN;

  /**
   * The lambda alias of the step lambda to be used for steps belonging to a pipeline job
   */
  public String STEP_LAMBDA_PIPELINE_ALIAS;

  /**
   * Additional target mappings for specific step classes.
   * Specific step classes can be "routed" to other Lambda Functions than the default one.
   * This configuration setting contains one entry per step class (specified by full qualified class name) to be "re-routed" and defines
   * the target Lambda ARN and the ARN of the invoker's role to be used for invoking the Lambda for that step class.
   *
   * The expected format is a JSON list of objects of which each is looking like:
   * {@code {"fullQualifiedStepClassName": "com.here.xyz.jobs.steps.impl.MySpecialStep", "stepLambdaArn": "arn:aws:lambda:...", "stepLambdaInvocationRoleArn": "arn:aws:iam::...:role/..."}}
   * The fullQualifiedStepClassName has to be unique across the list.
   *  (NOTE: Only subclasses of {@link com.here.xyz.jobs.steps.execution.LambdaBasedStep} can be specified and all subclasses
   *  of the specified class will be affected)
   * The stepLambdaArn has to be an ARN of a Lambda function.
   * The stepLambdaInvocationRoleArn has to be an ARN of an IAM role which the step function will assume when invoking
   *  the Lambda function for the respective step class. This role needs to have the necessary permissions to invoke the Lambda function.
   *
   * The stepLambdaArn and stepLambdaInvocationRoleArn values will override the default STEP_LAMBDA_ARN and the default invocation role
   * for steps of the respective step class.
   * If a step class is not listed here, the default STEP_LAMBDA_ARN and the default invocation role will be used for steps of that class.
   */
  public List<StepLambdaMapping> ALTERNATIVE_STEP_LAMBDA_MAPPINGS;

  private Map<String, StepLambdaMapping> alternativeStepLambdaMappings;

  public Map<String, StepLambdaMapping> getAlternativeStepLambdaMappings() {
    if (alternativeStepLambdaMappings == null)
      alternativeStepLambdaMappings = ALTERNATIVE_STEP_LAMBDA_MAPPINGS == null ? Map.of() : ALTERNATIVE_STEP_LAMBDA_MAPPINGS.stream()
          .collect(Collectors.toMap(StepLambdaMapping::fullQualifiedStepClassName, mapping -> mapping));

    return alternativeStepLambdaMappings;
  }

  /**
   * The ARN of the role needed for step function
   */
  public String STATE_MACHINE_ROLE;

  /**
   * Whether steps in a StepGraph can be executed in parallel at all within the target environment.
   */
  public boolean PARALLEL_STEPS_SUPPORTED = true;
  /**
   * How imports into empty layers are compiled: {@code TRIGGER} (the default) compiles every import into an empty layer as today,
   * with the insert trigger; {@code ROWS} compiles every qualifying one into the row flow, which converts the inputs into final
   * rows first and loads them without the trigger. Any other value is logged as an error and gives {@code TRIGGER}.
   * It is read when a job is compiled, so a compiled job keeps its step graph, and a resume continues on it.
   */
  public String EMPTY_LAYER_IMPORT_FLOW = "TRIGGER";

  /**
   * Whether the scheduler compares the access plans of two jobs instead of their resource keys to decide whether they may run
   * in parallel. The access plans are only compared if both jobs have a supported plan, otherwise the resource keys are compared.
   * The access plans are computed and stored at submit also while this is disabled.
   * This is the value at startup: {@code versionAwareConflictCheckEnabled} of {@code PUT /admin/service/scheduler/state} switches
   * it at runtime on the node that receives the request, until that node restarts.
   */
  public boolean VERSION_AWARE_CONFLICT_CHECK_ENABLED = false;

  /**
   * The number of times in a row that compiling a job again right before its first start may fail with an error that is expected to
   * go away (see {@link com.here.xyz.jobs.steps.JobCompiler.TransientCompilationError}). Up to then, the job stays PENDING and the next
   * check of the pending jobs tries again. The attempt that reaches this number fails the job.
   */
  public int MAX_TRANSIENT_REPLAN_FAILURES = 10;

  /**
   * A string that contains the full qualified class names of Job plugins, separated by comma
   */
  public String JOB_PLUGINS;

  /**
   * The RDS clusters whose writer minimum capacity the job service may raise for imports that request it
   * (see {@link com.here.xyz.jobs.steps.Config#WRITER_CAPACITY_MIN_INPUT_BYTES}), each with the minimum capacity (in ACUs) it is
   * restored to afterward. The expected format is a JSON object, e.g. {@code {"cluster-id": 0.5}}.
   * Unset or empty: the job service changes no cluster.
   */
  public Map<String, Double> WRITER_CAPACITY_CLUSTERS;

  /**
   * The minimum capacity (in ACUs) the job service raises the writer of a cluster to while an import that requested it runs. Capped at
   * the cluster's maximum capacity. It has to be the value of {@link #EMPTY_LAYER_IMPORT_MIN_WRITER_ACU} of the step Lambda.
   */
  public double WRITER_CAPACITY_RAISED_MIN_ACU = 128;

  /**
   * The minutes a raised cluster keeps the raised minimum capacity after its last import that requested it has ended.
   */
  public int WRITER_CAPACITY_RESTORE_GRACE_MINUTES = 10;

  /**
   * The hours after which the request of an import does not keep the minimum capacity raised anymore, also if the import is still
   * running.
   */
  public int WRITER_CAPACITY_MAX_LEASE_HOURS = 120;

  public List<String> jobPlugins() {
    return fromCommaSeparatedList(JOB_PLUGINS);
  }

  public record StepLambdaMapping(String fullQualifiedStepClassName, ARN stepLambdaArn, ARN stepLambdaInvocationRoleArn) {}
}

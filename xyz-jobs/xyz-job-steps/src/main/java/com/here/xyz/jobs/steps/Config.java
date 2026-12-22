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

import com.here.xyz.util.service.BaseConfig;
import java.net.URL;
import java.util.List;

public class Config extends BaseConfig {
  public static Config instance;

  {
    instance = this;
  }

  /**
   * The arn of the secret (in Secret Manager) that contains AWS bot credentials.
   */
  public String JOB_BOT_SECRET_ARN;

  /**
   * Hub-Endpoint
   */
  public String HUB_ENDPOINT;

  /**
   * ECPS_PHRASE of Default Connector
   */
  public String ECPS_PHRASE;

  /**
   * The S3 Bucket for all inputs / outputs of the job framework
   */
  public String JOBS_S3_BUCKET;

  /**
   * The S3 bucket that registered data references are copied into.
   */
  public String REFERENCES_BUCKET;

  /**
   * The IAM role ARN assumed by S3 Batch Operations for the references copy job.
   */
  public String S3_BATCH_OPS_ROLE_ARN;

  /**
   * The IAM role ARN assumed by S3 Batch Operations for the S3 batch copy job to an explicitly provided bucket.
   */
  public String S3_BATCH_COPY_TO_GIVEN_BUCKET_ROLE_ARN;

  /**
   * The DB hostname to be used inside the step lambda when running locally
   */
  public String LOCAL_DB_HOST_OVERRIDE;

  /**
   * The load balancer endpoint of the job API, to be used by other components to call the job API (admin-)endpoints.
   */
  public URL JOB_API_ENDPOINT;

  /**
   * A string that contains the full qualified class names of Job plugins, separated by comma
   */
  public String STEP_PLUGINS;

  /**
   * The estimated uncompressed input size (in bytes) from which an import into an empty layer requests the raised minimum capacity of
   * its database writer. The job service raises the minimum capacity of the writer for such an import and restores it afterward.
   * Unset or <= 0: no import requests it.
   */
  public Long WRITER_CAPACITY_MIN_INPUT_BYTES;

  /**
   * The number of tasks an import into an empty layer runs with once its database writer has the raised capacity. That is the case
   * only if all three conditions are met:
   * <ul>
   *   <li>the import has requested the raised writer capacity (see {@link #WRITER_CAPACITY_MIN_INPUT_BYTES}),</li>
   *   <li>the minimum capacity of the writer's cluster is at least {@link #EMPTY_LAYER_IMPORT_MIN_WRITER_ACU},</li>
   *   <li>the writer's current capacity (CloudWatch {@code ServerlessDatabaseCapacity}, role WRITER) is at least
   *   {@link #EMPTY_LAYER_IMPORT_MIN_WRITER_ACU}.</li>
   * </ul>
   * The conditions are checked again on every state check of the step. Running tasks are never stopped because of them.
   * Values above {@code TaskedImportFilesToSpace#MAX_EMPTY_LAYER_IMPORT_THREAD_COUNT} (64) are reduced to it. A higher limit needs a
   * change of the task claim path (the step lock is held until the claim's commit) and a code change.
   * Unset or <= 0: no import runs with more tasks than the default.
   */
  public Integer EMPTY_LAYER_IMPORT_THREAD_COUNT;

  /**
   * Whether an import into an empty layer that runs with {@link #EMPTY_LAYER_IMPORT_THREAD_COUNT} tasks starts them all at once,
   * instead of ramping up its concurrency step by step. Unset: false.
   */
  public Boolean EMPTY_LAYER_IMPORT_NO_RAMP_UP;

  /**
   * The capacity (in ACUs) the minimum capacity and the current capacity of the database writer need to have, before an import into an
   * empty layer runs with {@link #EMPTY_LAYER_IMPORT_THREAD_COUNT} tasks. It has to be the minimum capacity the job service raises the
   * writer to. Unset or <= 0: no import runs with more tasks than the default.
   */
  public Integer EMPTY_LAYER_IMPORT_MIN_WRITER_ACU;

  /**
   * The maximum number of task queries that may run on one database instance at the same time, up to which an import that
   * writes with the FeatureWriter (PLV8) starts additional tasks. The task queries of all tasked steps and jobs on the database
   * are counted. Unset or <= 0: no limit.
   * Other imports (into empty layers, express imports) are not limited by it. A running task is never interrupted because of
   * it, and a step without running tasks may always start one.
   */
  public Integer FEATURE_WRITER_IMPORT_MAX_TASKS_PER_DB;

  /**
   * The value of max_parallel_maintenance_workers for the database session that builds the index of a CreateIndex step.
   * Unset or negative: no SET is sent, the database's value applies.
   */
  public Integer CREATE_INDEX_MAX_PARALLEL_MAINTENANCE_WORKERS;
  /**
   * The value of maintenance_work_mem for the database session of each leaf build of the step BuildHashedHeadIndexes, a positive
   * integer with the unit kB, MB or GB, e.g. 512MB. Unset or blank: 1GB, not the database's value. An invalid value fails the import
   * before its load.
   */
  public String HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM;
  /**
   * The ARN of the worker function of the conversion of GeoJSON inputs into rows (ConvertGeoJsonToRows). Required for that step.
   */
  public String ROW_CONVERSION_WORKER_ARN;
  /**
   * The workers one conversion step runs at the same time at most, 1 to 1,000. Unset: 100. Read when a conversion plans, a resume
   * keeps the value of its plan.
   */
  public Integer ROW_CONVERSION_MAX_WORKERS_PER_STEP;
  /**
   * The bytes of an uncompressed input one part of a conversion covers, 16 MiB to 256 MiB. Unset: 256 MiB. Read when a conversion
   * plans, a resume keeps the value of its plan.
   */
  public Long ROW_CONVERSION_PART_BYTES;

  public List<String> stepPlugins() {
    return fromCommaSeparatedList(STEP_PLUGINS);
  }
}

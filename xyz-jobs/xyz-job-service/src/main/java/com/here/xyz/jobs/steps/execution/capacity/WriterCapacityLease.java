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

package com.here.xyz.jobs.steps.execution.capacity;

/**
 * The request of an import step for the raised minimum capacity of its database writer, as long as the import or the index steps of
 * its layer run.
 *
 * @param clusterId The ID of the writer's RDS cluster
 * @param jobId The ID of the job
 * @param stepId The ID of the import step
 * @param spaceId The ID of the target space
 * @param owner The owner of the job
 * @param processType The process type of the job, "none" if the job has no process
 * @param inputBytes The estimated uncompressed input size of the import
 * @param requestedAt When the import has requested the raised capacity (epoch ms)
 */
public record WriterCapacityLease(String clusterId, String jobId, String stepId, String spaceId, String owner, String processType,
    long inputBytes, long requestedAt) {

  String key() {
    return jobId + "/" + stepId;
  }
}

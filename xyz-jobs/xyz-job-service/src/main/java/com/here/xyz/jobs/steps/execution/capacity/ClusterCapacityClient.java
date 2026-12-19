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

import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Reads and changes the Serverless v2 scaling configuration and the tags of RDS clusters.
 */
public interface ClusterCapacityClient {

  /**
   * @param id The cluster ID
   * @param arn The cluster ARN
   * @param status The cluster status, e.g. "available" or "modifying"
   * @param minCapacity The minimum capacity (in ACUs), -1 without a Serverless v2 scaling configuration
   * @param maxCapacity The maximum capacity (in ACUs), -1 without a Serverless v2 scaling configuration
   * @param tags The tags of the cluster
   */
  record ClusterState(String id, String arn, String status, double minCapacity, double maxCapacity, Map<String, String> tags) {}

  /**
   * @return The clusters that exist
   */
  List<ClusterState> describe(Collection<String> clusterIds);

  void setScaling(String clusterId, double minCapacity, double maxCapacity);

  void addTag(String clusterArn, String key, String value);

  void removeTag(String clusterArn, String key);
}

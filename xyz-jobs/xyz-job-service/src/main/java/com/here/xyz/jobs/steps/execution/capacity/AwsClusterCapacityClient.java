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

import com.here.xyz.jobs.steps.resources.AwsRDSClient;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import software.amazon.awssdk.services.rds.model.DBCluster;
import software.amazon.awssdk.services.rds.model.ServerlessV2ScalingConfigurationInfo;
import software.amazon.awssdk.services.rds.model.Tag;

public class AwsClusterCapacityClient implements ClusterCapacityClient {

  @Override
  public List<ClusterState> describe(Collection<String> clusterIds) {
    return AwsRDSClient.getInstance().describeClusters(clusterIds).stream()
        .map(AwsClusterCapacityClient::toClusterState)
        .toList();
  }

  @Override
  public void setScaling(String clusterId, double minCapacity, double maxCapacity) {
    AwsRDSClient.getInstance().modifyServerlessV2Scaling(clusterId, minCapacity, maxCapacity);
  }

  @Override
  public void addTag(String clusterArn, String key, String value) {
    AwsRDSClient.getInstance().addTag(clusterArn, key, value);
  }

  @Override
  public void removeTag(String clusterArn, String key) {
    AwsRDSClient.getInstance().removeTag(clusterArn, key);
  }

  private static ClusterState toClusterState(DBCluster cluster) {
    ServerlessV2ScalingConfigurationInfo scaling = cluster.serverlessV2ScalingConfiguration();
    Map<String, String> tags = cluster.tagList().stream().collect(Collectors.toMap(Tag::key, Tag::value, (first, second) -> second));
    return new ClusterState(cluster.dbClusterIdentifier(), cluster.dbClusterArn(), cluster.status(),
        scaling == null || scaling.minCapacity() == null ? -1 : scaling.minCapacity(),
        scaling == null || scaling.maxCapacity() == null ? -1 : scaling.maxCapacity(), tags);
  }
}

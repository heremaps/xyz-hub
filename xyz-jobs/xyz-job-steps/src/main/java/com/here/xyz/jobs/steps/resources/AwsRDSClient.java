/*
 * Copyright (C) 2017-2024 HERE Europe B.V.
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

package com.here.xyz.jobs.steps.resources;

import java.util.Collection;
import java.util.List;
import software.amazon.awssdk.services.rds.RdsClient;
import software.amazon.awssdk.services.rds.RdsClientBuilder;
import software.amazon.awssdk.services.rds.model.AddTagsToResourceRequest;
import software.amazon.awssdk.services.rds.model.DBCluster;
import software.amazon.awssdk.services.rds.model.DbClusterNotFoundException;
import software.amazon.awssdk.services.rds.model.DescribeDbClustersRequest;
import software.amazon.awssdk.services.rds.model.DescribeDbClustersResponse;
import software.amazon.awssdk.services.rds.model.Filter;
import software.amazon.awssdk.services.rds.model.ModifyDbClusterRequest;
import software.amazon.awssdk.services.rds.model.RemoveTagsFromResourceRequest;
import software.amazon.awssdk.services.rds.model.ServerlessV2ScalingConfiguration;
import software.amazon.awssdk.services.rds.model.Tag;

public class AwsRDSClient {

  private static final AwsRDSClient instance = new AwsRDSClient();
  private final RdsClient client;

  private AwsRDSClient() {
    RdsClientBuilder builder = RdsClient.builder();

    this.client = builder.build();
  }

  public static AwsRDSClient getInstance() {
    return instance;
  }

  public DBCluster getRDSClusterConfig(String clusterId) {
    try {
      DescribeDbClustersResponse response = client.describeDBClusters(DescribeDbClustersRequest.builder()
              .dbClusterIdentifier(clusterId)
              .build());
      return response.hasDbClusters() && !response.dbClusters().isEmpty() ? response.dbClusters().get(0) : null;
    } catch (DbClusterNotFoundException e) {
      return null;
    }
  }

  /**
   * @param clusterIds The IDs of the clusters to describe
   * @return The clusters that exist, including their tags
   */
  public List<DBCluster> describeClusters(Collection<String> clusterIds) {
    if (clusterIds.isEmpty())
      return List.of();
    return client.describeDBClustersPaginator(DescribeDbClustersRequest.builder()
            .filters(Filter.builder().name("db-cluster-id").values(clusterIds).build())
            .build())
        .dbClusters().stream()
        .toList();
  }

  /**
   * Changes only the Serverless v2 scaling configuration of the cluster, immediately.
   */
  public void modifyServerlessV2Scaling(String clusterId, double minCapacity, double maxCapacity) {
    client.modifyDBCluster(ModifyDbClusterRequest.builder()
        .dbClusterIdentifier(clusterId)
        .serverlessV2ScalingConfiguration(ServerlessV2ScalingConfiguration.builder()
            .minCapacity(minCapacity)
            .maxCapacity(maxCapacity)
            .build())
        .applyImmediately(true)
        .build());
  }

  public void addTag(String clusterArn, String key, String value) {
    client.addTagsToResource(AddTagsToResourceRequest.builder()
        .resourceName(clusterArn)
        .tags(Tag.builder().key(key).value(value).build())
        .build());
  }

  public void removeTag(String clusterArn, String key) {
    client.removeTagsFromResource(RemoveTagsFromResourceRequest.builder()
        .resourceName(clusterArn)
        .tagKeys(key)
        .build());
  }

}

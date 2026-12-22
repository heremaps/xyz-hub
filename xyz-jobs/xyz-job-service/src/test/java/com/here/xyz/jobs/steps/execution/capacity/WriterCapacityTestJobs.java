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

import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.RuntimeInfo.State;
import com.here.xyz.jobs.RuntimeStatus;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.StepGraph;
import com.here.xyz.jobs.steps.impl.AnalyzeSpaceTable;
import com.here.xyz.jobs.steps.impl.AttachHashedHead;
import com.here.xyz.jobs.steps.impl.CreateIndex;
import com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace;
import com.here.xyz.jobs.service.Config;

/**
 * Jobs with imports that request the raised writer capacity, built in memory as the job store returns them.
 */
final class WriterCapacityTestJobs {
  static final long INPUT_BYTES = 300L * 1024 * 1024 * 1024;

  private WriterCapacityTestJobs() {}

  static void initConfig() {
    if (Config.instance == null)
      new Config();
  }

  static TaskedImportFilesToSpace requestingImport(String spaceId, String clusterId, long requestedAt, State state) {
    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
        .withSpaceId(spaceId)
        .withWriterCapacityRequested(true)
        .withWriterCapacityRequestedAt(requestedAt)
        .withWriterClusterId(clusterId)
        .withInputByteSize(INPUT_BYTES)
        .withInputFileCount(10);
    return withState(step, state);
  }

  static CreateIndex createIndex(String spaceId, State state) {
    return withState(new CreateIndex().withSpaceId(spaceId), state);
  }

  static AnalyzeSpaceTable analyze(String spaceId, State state) {
    return withState(new AnalyzeSpaceTable().withSpaceId(spaceId), state);
  }

  static BuildHashedHeadIndexes buildLeafIndexes(String spaceId, State state) {
    return withState(new BuildHashedHeadIndexes().withSpaceId(spaceId), state);
  }

  static AttachHashedHead attach(String spaceId, State state) {
    return withState(new AttachHashedHead().withSpaceId(spaceId), state);
  }

  static <S extends Step> S withState(S step, State state) {
    step.getStatus().setState(state);
    return step;
  }

  static Job job(String jobId, State state, Step... steps) {
    StepGraph graph = new StepGraph();
    for (Step step : steps)
      graph.addExecution(step);
    return new Job()
        .withId(jobId)
        .withOwner("owner-" + jobId)
        .withStatus(new RuntimeStatus().withState(state))
        .withSteps(graph);
  }

  /**
   * A running job with one running import into an empty layer on the cluster, which requested the raised capacity at the provided time.
   */
  static Job runningImport(String jobId, String clusterId, long requestedAt) {
    return job(jobId, State.RUNNING, requestingImport("space-" + jobId, clusterId, requestedAt, State.RUNNING));
  }
}

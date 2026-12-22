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

import static com.here.xyz.jobs.RuntimeInfo.State.CANCELLED;
import static com.here.xyz.jobs.RuntimeInfo.State.CANCELLING;
import static com.here.xyz.jobs.RuntimeInfo.State.FAILED;
import static com.here.xyz.jobs.RuntimeInfo.State.PENDING;
import static com.here.xyz.jobs.RuntimeInfo.State.RUNNING;
import static com.here.xyz.jobs.RuntimeInfo.State.SUCCEEDED;
import static com.here.xyz.jobs.steps.execution.capacity.WriterCapacityTestJobs.INPUT_BYTES;
import static com.here.xyz.jobs.steps.execution.capacity.WriterCapacityTestJobs.analyze;
import static com.here.xyz.jobs.steps.execution.capacity.WriterCapacityTestJobs.attach;
import static com.here.xyz.jobs.steps.execution.capacity.WriterCapacityTestJobs.buildLeafIndexes;
import static com.here.xyz.jobs.steps.execution.capacity.WriterCapacityTestJobs.createIndex;
import static com.here.xyz.jobs.steps.execution.capacity.WriterCapacityTestJobs.job;
import static com.here.xyz.jobs.steps.execution.capacity.WriterCapacityTestJobs.requestingImport;
import static com.here.xyz.jobs.steps.execution.capacity.WriterCapacityTestJobs.runningImport;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.RuntimeInfo.State;
import com.here.xyz.jobs.processes.Maintain;
import com.here.xyz.jobs.steps.execution.capacity.WriterCapacityLeases.Leases;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class WriterCapacityLeasesTest {
  private static final long NOW = 1_800_000_000_000L;
  private static final long MAX_LEASE = Duration.ofHours(120).toMillis();
  private static final String CLUSTER = "cluster-1";

  @BeforeAll
  static void initConfig() {
    WriterCapacityTestJobs.initConfig();
  }

  @Test
  void runningRequestingImportHasALease() {
    Job job = runningImport("job1", CLUSTER, NOW - 1000);
    Leases leases = leases(job);
    assertEquals(1, leases.of(CLUSTER).size());
    WriterCapacityLease lease = leases.of(CLUSTER).get(0);
    TaskedImportFilesToSpace step = (TaskedImportFilesToSpace) job.getSteps().stepStream().findFirst().get();
    assertEquals(new WriterCapacityLease(CLUSTER, "job1", step.getId(), "space-job1", "owner-job1", "none", INPUT_BYTES, NOW - 1000),
        lease);
    assertTrue(leases.expired().isEmpty());
  }

  @Test
  void runningIndexStepOfTheLayerKeepsTheLease() {
    assertEquals(1, leases(job("job1", RUNNING,
        requestingImport("layer", CLUSTER, NOW, SUCCEEDED),
        createIndex("layer", RUNNING),
        analyze("layer", PENDING))).of(CLUSTER).size());
  }

  @Test
  void runningLeafIndexBuildOrAttachOfTheLayerKeepsTheLease() {
    assertEquals(1, leases(job("job1", RUNNING,
        requestingImport("layer", CLUSTER, NOW, SUCCEEDED),
        buildLeafIndexes("layer", RUNNING),
        attach("layer", PENDING))).of(CLUSTER).size());
    assertEquals(1, leases(job("job1", RUNNING,
        requestingImport("layer", CLUSTER, NOW, SUCCEEDED),
        buildLeafIndexes("layer", SUCCEEDED),
        attach("layer", RUNNING))).of(CLUSTER).size());
  }

  @Test
  void noLeaseOnceAllStepsOfTheLayerHaveEnded() {
    assertEquals(0, leases(job("job1", RUNNING,
        requestingImport("layer", CLUSTER, NOW, SUCCEEDED),
        createIndex("layer", SUCCEEDED),
        analyze("layer", SUCCEEDED),
        createIndex("other-layer", RUNNING))).activeCount());
  }

  @Test
  void jobThatIsNotRunningHasNoLease() {
    for (State state : List.of(FAILED, CANCELLING, CANCELLED))
      assertEquals(0, leases(job("job1", state,
          requestingImport("layer", CLUSTER, NOW, RUNNING),
          createIndex("layer", PENDING))).activeCount(), state.name());
  }

  @Test
  void resumedJobWithAPendingIndexStepHasALease() {
    //A resume sets the failed step back to PENDING, the import has succeeded before
    assertEquals(1, leases(job("job1", RUNNING,
        requestingImport("layer", CLUSTER, NOW - Duration.ofHours(30).toMillis(), SUCCEEDED),
        createIndex("layer", SUCCEEDED),
        createIndex("layer", PENDING))).of(CLUSTER).size());
  }

  @Test
  void leaseExpiresAfterTheMaximumTime() {
    Leases leases = leases(runningImport("job1", CLUSTER, NOW - Duration.ofHours(121).toMillis()));
    assertEquals(0, leases.activeCount());
    assertEquals(1, leases.expired().size());
    assertEquals("job1", leases.expired().get(0).jobId());
  }

  @Test
  void leasesAreCountedPerCluster() {
    Leases leases = leases(runningImport("job1", CLUSTER, NOW), runningImport("job2", CLUSTER, NOW),
        runningImport("job3", "cluster-2", NOW));
    assertEquals(2, leases.of(CLUSTER).size());
    assertEquals(1, leases.of("cluster-2").size());
    assertEquals(3, leases.activeCount());
  }

  @Test
  void importWithoutClusterOrRequestHasNoLease() {
    TaskedImportFilesToSpace notRequested = requestingImport("layer-2", CLUSTER, NOW, RUNNING).withWriterCapacityRequested(false);
    assertEquals(0, leases(job("job1", RUNNING, requestingImport("layer-1", null, NOW, RUNNING), notRequested)).activeCount());
  }

  @Test
  void processTypeIsTheProcessClass() {
    Job job = runningImport("job1", CLUSTER, NOW).withProcess(new Maintain());
    assertEquals("Maintain", leases(job).of(CLUSTER).get(0).processType());
  }

  private static Leases leases(Job... jobs) {
    return WriterCapacityLeases.fromJobs(List.of(jobs), NOW, MAX_LEASE);
  }
}

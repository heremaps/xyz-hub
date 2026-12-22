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

import static com.here.xyz.jobs.RuntimeInfo.State.RUNNING;

import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.impl.AnalyzeSpaceTable;
import com.here.xyz.jobs.steps.impl.AttachHashedHead;
import com.here.xyz.jobs.steps.impl.CreateIndex;
import com.here.xyz.jobs.steps.impl.SpaceBasedStep;
import com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Derives the leases on the raised writer capacity from the running jobs of the job store.
 * <p>
 * An import step of a RUNNING job has a lease if it has requested the raised capacity for a known cluster, and if the import step or
 * any index step ({@link CreateIndex}, {@link AnalyzeSpaceTable}, {@link BuildHashedHeadIndexes}, {@link AttachHashedHead}) of the same
 * job and layer has not ended yet. A lease expires after the configured maximum time since the request, also if the steps still run.
 * </p>
 */
public final class WriterCapacityLeases {

  private WriterCapacityLeases() {}

  /**
   * @param active The active leases per cluster ID
   * @param expired The leases of steps that still run, but whose request is older than the maximum lease time
   */
  public record Leases(Map<String, List<WriterCapacityLease>> active, List<WriterCapacityLease> expired) {

    public List<WriterCapacityLease> of(String clusterId) {
      return active.getOrDefault(clusterId, List.of());
    }

    public int activeCount() {
      return active.values().stream().mapToInt(List::size).sum();
    }
  }

  /**
   * @param runningJobs The running jobs, including their steps
   * @param now The current time (epoch ms)
   * @param maxLeaseMillis The time after a request at which its lease expires
   */
  public static Leases fromJobs(List<Job> runningJobs, long now, long maxLeaseMillis) {
    Map<String, List<WriterCapacityLease>> active = new TreeMap<>();
    List<WriterCapacityLease> expired = new ArrayList<>();
    for (Job job : runningJobs) {
      if (job.getStatus() == null || job.getStatus().getState() != RUNNING || job.getSteps() == null)
        continue;
      List<Step> steps = job.getSteps().stepStream().toList();
      for (Step step : steps) {
        if (!(step instanceof TaskedImportFilesToSpace importStep) || !importStep.isWriterCapacityRequested()
            || importStep.getWriterClusterId() == null || !layerInProgress(importStep, steps))
          continue;
        WriterCapacityLease lease = new WriterCapacityLease(importStep.getWriterClusterId(), job.getId(), importStep.getId(),
            importStep.getSpaceId(), job.getOwner(), processType(job), importStep.getInputByteSize(),
            importStep.getWriterCapacityRequestedAt());
        if (now - lease.requestedAt() < maxLeaseMillis)
          active.computeIfAbsent(lease.clusterId(), clusterId -> new ArrayList<>()).add(lease);
        else
          expired.add(lease);
      }
    }
    return new Leases(active, expired);
  }

  private static boolean layerInProgress(TaskedImportFilesToSpace importStep, List<Step> steps) {
    return steps.stream()
        .filter(step -> step == importStep || isIndexStep(step)
            && Objects.equals(((SpaceBasedStep<?>) step).getSpaceId(), importStep.getSpaceId()))
        .anyMatch(step -> step.getStatus() != null && !step.getStatus().getState().isFinal());
  }

  /**
   * The steps after an import that build the indexes of its layer: CreateIndex and AnalyzeSpaceTable, and for an import of row files
   * the index builds of the leaves of the detached head and its attach.
   */
  private static boolean isIndexStep(Step step) {
    return step instanceof CreateIndex || step instanceof AnalyzeSpaceTable || step instanceof BuildHashedHeadIndexes
        || step instanceof AttachHashedHead;
  }

  private static String processType(Job job) {
    return job.getProcess() == null ? "none" : job.getProcess().getClass().getSimpleName();
  }
}

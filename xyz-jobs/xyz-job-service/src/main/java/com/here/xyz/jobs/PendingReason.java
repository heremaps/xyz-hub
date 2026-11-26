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

package com.here.xyz.jobs;

import static com.here.xyz.jobs.PendingReason.Kind.OLDER_PENDING;
import static com.here.xyz.jobs.PendingReason.Kind.PAUSED;
import static com.here.xyz.jobs.PendingReason.Kind.POLICY;
import static com.here.xyz.jobs.PendingReason.Kind.RUNNING_CONFLICT;
import static com.here.xyz.jobs.PendingReason.Kind.VIRTUAL_UNITS;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonInclude.Include;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.steps.claims.ClaimMode;
import com.here.xyz.jobs.steps.execution.JobExecutor.ResourceConflict;
import java.util.Objects;

/**
 * Why a job is still PENDING, see {@link RuntimeStatus#getPendingReason()}.
 * <p>
 * The kind and the modes are stored as strings, so that a value which is unknown to this code version never makes a stored job
 * undeserializable.
 * </p>
 */
@JsonInclude(Include.NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
public final class PendingReason implements XyzSerializable {
  @JsonProperty
  private String kind;
  @JsonProperty
  private String resource;
  @JsonProperty
  private String ownMode;
  @JsonProperty
  private String otherMode;
  @JsonProperty
  private String blockingJobId;
  @JsonProperty
  private int otherBlockers;

  public enum Kind {
    //A RUNNING job uses a resource of the job in a conflicting way
    RUNNING_CONFLICT,
    //An older PENDING job uses a resource of the job in a conflicting way and has to start first
    OLDER_PENDING,
    //An execution resource has not enough free virtual units
    VIRTUAL_UNITS,
    //A RUNNING job matches an execution policy of the job
    POLICY,
    //The scheduler is paused
    PAUSED
  }

  //Only needed for deserialization purposes
  private PendingReason() {}

  private PendingReason(Kind kind, String resource, ClaimMode ownMode, ClaimMode otherMode, String blockingJobId, int otherBlockers) {
    this.kind = kind.name();
    this.resource = resource;
    this.ownMode = ownMode == null ? null : ownMode.name();
    this.otherMode = otherMode == null ? null : otherMode.name();
    this.blockingJobId = blockingJobId;
    this.otherBlockers = otherBlockers;
  }

  /**
   * @param conflict The conflict with the blocking job, may be null if it is not known
   * @param blockingJobId The ID of the RUNNING job that blocks the job
   * @param otherBlockers The number of further RUNNING jobs that block the job
   */
  public static PendingReason runningConflict(ResourceConflict conflict, String blockingJobId, int otherBlockers) {
    return conflict(RUNNING_CONFLICT, conflict, blockingJobId, otherBlockers);
  }

  /**
   * @param conflict The conflict with the blocking job, may be null if it is not known
   * @param blockingJobId The ID of the older PENDING job that has to start first
   * @param otherBlockers The number of further older PENDING jobs that block the job
   */
  public static PendingReason olderPending(ResourceConflict conflict, String blockingJobId, int otherBlockers) {
    return conflict(OLDER_PENDING, conflict, blockingJobId, otherBlockers);
  }

  private static PendingReason conflict(Kind kind, ResourceConflict conflict, String blockingJobId, int otherBlockers) {
    return conflict == null ? new PendingReason(kind, null, null, null, blockingJobId, otherBlockers)
        : new PendingReason(kind, conflict.resourceKey(), conflict.ownMode(), conflict.otherMode(), blockingJobId, otherBlockers);
  }

  /**
   * @param resource The execution resource without enough free virtual units
   */
  public static PendingReason virtualUnits(String resource) {
    return new PendingReason(VIRTUAL_UNITS, resource, null, null, null, 0);
  }

  /**
   * @param blockingJobId The ID of the RUNNING job that matches an execution policy of the job
   * @param otherBlockers The number of further RUNNING jobs that match an execution policy of the job
   */
  public static PendingReason policy(String blockingJobId, int otherBlockers) {
    return new PendingReason(POLICY, null, null, null, blockingJobId, otherBlockers);
  }

  public static PendingReason paused() {
    return new PendingReason(PAUSED, null, null, null, null, 0);
  }

  /**
   * @return The kind of the reason, one of {@link Kind}, or another value if it was written by another code version
   */
  public String getKind() {
    return kind;
  }

  public String getResource() {
    return resource;
  }

  public String getOwnMode() {
    return ownMode;
  }

  public String getOtherMode() {
    return otherMode;
  }

  public String getBlockingJobId() {
    return blockingJobId;
  }

  public int getOtherBlockers() {
    return otherBlockers;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o)
      return true;
    if (!(o instanceof PendingReason other))
      return false;
    return otherBlockers == other.otherBlockers && Objects.equals(kind, other.kind) && Objects.equals(resource, other.resource)
        && Objects.equals(ownMode, other.ownMode) && Objects.equals(otherMode, other.otherMode)
        && Objects.equals(blockingJobId, other.blockingJobId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(kind, resource, ownMode, otherMode, blockingJobId, otherBlockers);
  }

  @Override
  public String toString() {
    StringBuilder sb = new StringBuilder(String.valueOf(kind));
    if (resource != null)
      sb.append(" on ").append(resource);
    if (ownMode != null || otherMode != null)
      sb.append(" (own mode ").append(ownMode).append(", other mode ").append(otherMode).append(")");
    if (blockingJobId != null)
      sb.append(", blocked by job ").append(blockingJobId);
    if (otherBlockers > 0)
      sb.append(" and ").append(otherBlockers).append(" other job(s)");
    return sb.toString();
  }
}

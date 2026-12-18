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

package com.here.xyz.jobs.config;

import static com.here.xyz.jobs.RuntimeInfo.State.FAILED;

import com.amazonaws.services.dynamodbv2.model.ConditionalCheckFailedException;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.PendingReason;
import com.here.xyz.jobs.RuntimeInfo.State;
import com.here.xyz.jobs.RuntimeStatus;
import com.here.xyz.jobs.service.JobService;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.util.di.ImplementationProvider;
import com.here.xyz.util.service.Initializable;
import io.vertx.core.Future;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public abstract class JobConfigClient implements Initializable {

  public static JobConfigClient getInstance() {
    return Provider.provideInstance();
  }

  /**
   * Tells whether the specified error is the failure of a conditional write, e.g., of {@link #updateStatus(Job, State)}
   * because the job's stored state did not match the expected previous state.
   *
   * @param error The error by which a write failed
   * @return true, if the write failed because its condition was not met
   */
  public static boolean isStateConflict(Throwable error) {
    for (Throwable t = error; t != null; t = t.getCause() == t ? null : t.getCause())
      if (t instanceof ConditionalCheckFailedException)
        return true;
    return false;
  }

  protected static <T> boolean matchesFilteredValues(FilteredValues<T> filter, T actualValue) {
    if (filter == null || filter.values().isEmpty()) return true;
    boolean match = filter.values().contains(actualValue);
    return filter.include() ? match : !match;
  }

  public static abstract class Provider implements ImplementationProvider {
    private static JobConfigClient client;
    public Provider() {}
    protected abstract JobConfigClient getInstance();
    private static JobConfigClient provideInstance() {
      if (client == null)
        client = ImplementationProvider.loadProvider(Provider.class).getInstance();
      return client;
    }
  }

  public abstract Future<Job> loadJob(String jobId);

  /**
   * Load all jobs.
   * @return A list of all jobs
   */
  public abstract Future<List<Job>> loadJobs();

  /**
   * Loads a list of {@link Job} entities filtered by the provided criteria.
   * <p>
   * Each filter uses {@link FilteredValues}, which defines a set of values and whether to include or exclude matches.
   * If a filter is {@code null} or has an empty value set, it is ignored.
   *
   * @param newerThan    Filter on the job creation timestamp. If {@code include} is true, selects jobs with {@code createdAt > value};
   *                     otherwise, selects jobs with {@code createdAt <= value}. Only the first value in the set is used.
   * @param sourceTypes  Filters jobs by source type class name. If {@code include} is true, matches any source type in the set;
   *                     if false, excludes those source types.
   * @param targetTypes  Filters jobs by target type class name. Works the same way as {@code sourceTypes}.
   * @param processTypes Filters jobs by process type class name. Works the same way as {@code sourceTypes}.
   * @param resourceKeys Filters jobs by resource keys. If {@code include} is true, includes jobs containing any of the keys;
   *                     if false, excludes jobs containing all of the keys.
   * @param stateTypes   Filters jobs by their {@link State}. If {@code include} is true, includes jobs with any of the given states;
   *                     otherwise, excludes them.
   * @return a {@link Future} containing the filtered list of jobs
   */
  public abstract Future<List<Job>> loadJobs(FilteredValues<Long> newerThan, FilteredValues<Long> olderThan,
      FilteredValues<String> sourceTypes, FilteredValues<String> targetTypes, FilteredValues<String> processTypes,
      FilteredValues<String> resourceKeys, FilteredValues<State> stateTypes);

  /**
   * Load all jobs that are having the specified state.
   * @param state
   * @return
   */
  public abstract Future<List<Job>> loadJobs(State state);

  /**
   * Load all jobs related to a specified resourceKey (e.g., space ID).
   * @param resourceKey
   * @return
   */
  public abstract Future<Set<Job>> loadJobsByPrimaryResourceKey(String resourceKey);

  public Future<Set<Job>> loadJobsByPrimaryResourceKey(String resourceKey, FilteredValues<State> states) {
    return loadJobsByPrimaryResourceKey(resourceKey).map(jobs -> jobs.stream()
        .filter(job -> matchesFilteredValues(states, job.getStatus().getState()))
        .collect(Collectors.toSet()));
  }

  /**
   * Load all jobs related to a specified resourceKey (e.g., space ID) that are having the specified state.
   * @param resourceKey
   * @return
   */
  public abstract Future<List<Job>> loadJobs(String resourceKey, State state);

  /**
   * Load all jobs related to any of the specified resource keys (e.g., space ID) that are having the specified state.
   * @param resourceKeys A set of resource keys for which to find the jobs
   * @param state A state by which to filter the resulting jobs
   * @return
   */
  public abstract Future<Set<Job>> loadJobs(Set<String> resourceKeys, State state);

  /**
   * Returns the same jobs as {@link #loadJobs(Set, State)}, but implementations may leave out the step graph
   * ({@link Job#getSteps()} may be {@code null}) to avoid loading it.
   * Meant for checks that only read the jobs' ID, status, creation time, source / target and resource keys.
   * The returned jobs must not be stored, as that would drop their step graph.
   *
   * @param resourceKeys A set of resource keys for which to find the jobs
   * @param state A state by which to filter the resulting jobs
   * @return The jobs, possibly without their steps
   */
  public Future<Set<Job>> loadJobsWithoutSteps(Set<String> resourceKeys, State state) {
    return loadJobs(resourceKeys, state);
  }

  public abstract Future<Void> storeJob(Job job);

  /**
   * Atomically updates the state of a job by ensuring the expectedPreviousState is matching just before writing.
   * @param job
   * @param expectedPreviousState
   * @return
   */
  public abstract Future<Void> updateState(Job job, State expectedPreviousState);

  /**
   * Updates only the status of the specified job atomically, by ensuring a specific previous state
   * @param job The job of which to update the status object
   * @param expectedPreviousState The previous state of the job's status or null if the previous state should not be checked
   * @return A future which succeeds if the update was performed and fails if there was an error or the previous state was not matching
   *  (see {@link #isStateConflict(Throwable)})
   */
  public abstract Future<Void> updateStatus(Job job, State expectedPreviousState);

  /**
   * Updates the status, the access plan and the calculated resource loads of the specified job atomically, by ensuring a specific
   * previous state. Nothing else of the job is changed.
   * @param job The job of which to update the status object, the access plan and the resource loads
   * @param expectedPreviousState The previous state of the job's status or null if the previous state should not be checked
   * @return A future which succeeds if the update was performed and fails if there was an error or the previous state was not matching
   *  (see {@link #isStateConflict(Throwable)})
   */
  public abstract Future<Void> updateStatusAndAccessPlan(Job job, State expectedPreviousState);

  /**
   * Updates only the pending reason in the status of the specified job ({@link RuntimeStatus#getPendingReason()}).
   * The update is conditional on the job's stored state being PENDING. It does not change the status' update time
   * ({@link RuntimeStatus#getUpdatedAt()}), nor any other part of the job.
   *
   * @param job The job of which to update the pending reason
   * @param pendingReason The new pending reason, or null to remove it
   * @return A future which succeeds if the update was performed and fails if there was an error or the stored state of the job was
   *  not PENDING (see {@link #isStateConflict(Throwable)})
   */
  public abstract Future<Void> updatePendingReason(Job job, PendingReason pendingReason);

  /**
   * Updates the pending reason in the status of the specified job ({@link RuntimeStatus#getPendingReason()}) and its access plan in
   * one write. Like {@link #updatePendingReason(Job, PendingReason)}, the update is conditional on the job's stored state being PENDING
   * and does not change the status' update time. Nothing else of the job is changed, also not its steps or its resource loads.
   *
   * @param job The job of which to store the access plan, a null access plan removes the stored one
   * @param pendingReason The new pending reason, must not be null
   * @return A future which succeeds if the update was performed and fails if there was an error or the stored state of the job was
   *  not PENDING (see {@link #isStateConflict(Throwable)})
   */
  public abstract Future<Void> updatePendingReasonAndAccessPlan(Job job, PendingReason pendingReason);

  /**
   * Updates only the number of transient replan failures of the specified job ({@link Job#getTransientReplanFailures()}).
   * Like {@link #updatePendingReason(Job, PendingReason)}, the update is conditional on the job's stored state being PENDING and does
   * not change the status' update time, nor any other part of the job.
   *
   * @param job The job of which to update the number
   * @param transientReplanFailures The new number, 0 removes the stored one
   * @return A future which succeeds if the update was performed and fails if there was an error or the stored state of the job was
   *  not PENDING (see {@link #isStateConflict(Throwable)})
   */
  public abstract Future<Void> updateTransientReplanFailures(Job job, int transientReplanFailures);

  /**
   * Updates only one step of the specified job without overwriting the whole job configuration.
   * A step that is stored in a final state already is not overwritten.
   * @param job The job of which to update one step
   * @param newStep The step to be overwritten on the job
   * @return
   */
  public abstract Future<Void> updateStep(Job job, Step<?> newStep);

  /**
   * Loads a single step of a job directly by {@code jobId} + {@code stepId}
   *
   * @param jobId  the owning job id
   * @param stepId the step id
   * @return the step, or {@code null} if no such step exists
   */
  public abstract Future<Step> loadStep(String jobId, String stepId);

  public abstract Future<Void> deleteJob(String jobId);

  /**
   * Rebuilds a full {@link Job} from a stored (possibly {@code $ref}-form) job item map.
   *
   * @param jobItem the stored job item (its {@code steps} may be {@code $ref} placeholders)
   * @return the fully-hydrated job
   */
  public abstract Future<Job> hydrateJob(Map<String, Object> jobItem);

  /**
   * Deletes only the separately-stored step configs of a job.
   *
   * @param jobId the job whose step configs to delete
   */
  public abstract Future<Void> deleteStepConfigs(String jobId);

  /**
   * Deletes only the specified separately-stored step configs of a job, e.g., the steps of a step graph that was replaced
   * by a new compilation of the job.
   *
   * @param jobId the job whose step configs to delete
   * @param stepIds the IDs of the steps to delete
   */
  public abstract Future<Void> deleteStepConfigs(String jobId, List<String> stepIds);

  /*
  TODO: Provide a more generic variant of the method #loadJobs ...
  E.g.:
  public abstract Future<List<Job>> loadJobs(List<State> states, long completedBefore);
   */

  @Deprecated
  public Future<List<Job>> loadNonResumableFailedJobsOlderThan(int olderThanInMs) {
    return loadJobs(FAILED)
        .map(failedJobs -> failedJobs.stream()
            //Keep only jobs that are non-resumable
            .filter(job -> !job.isResumable())
            //Keep only jobs that are older than provided timestamp
            .filter(job -> (JobService.currentTimeMillis() - job.getCreatedAt()) > olderThanInMs)
            .toList());
  }

  public record FilteredValues<T>(boolean include, Set<T> values){ }
}

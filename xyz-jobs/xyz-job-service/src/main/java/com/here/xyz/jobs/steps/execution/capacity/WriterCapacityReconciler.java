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
import static java.util.concurrent.TimeUnit.SECONDS;

import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.config.JobConfigClient;
import com.here.xyz.jobs.service.Config;
import com.here.xyz.jobs.steps.execution.capacity.ClusterCapacityClient.ClusterState;
import com.here.xyz.jobs.steps.execution.capacity.WriterCapacityLeases.Leases;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.services.rds.model.InvalidDbClusterStateException;

/**
 * Raises the minimum capacity of the writer of a listed RDS cluster while imports that requested it run, and restores it afterward.
 * <p>
 * Every cycle derives the leases from the running jobs of the job store (see {@link WriterCapacityLeases}), so several imports on the
 * same cluster keep the capacity raised until the last of them has ended, and a failed or cancelled job ends its lease. Per listed
 * cluster ({@link Config#WRITER_CAPACITY_CLUSTERS}):
 * </p>
 * <ul>
 *   <li>A cluster with the tag {@value #AUTOMATION_TAG}=off is skipped.</li>
 *   <li>A cluster whose status is not "available" is left as it is until it is available again.</li>
 *   <li>With a lease and a minimum capacity below the raised value ({@link Config#WRITER_CAPACITY_RAISED_MIN_ACU}, capped at the
 *   cluster's maximum), the cluster gets the tag {@value #RAISED_AT_TAG} and then the raised minimum capacity.</li>
 *   <li>Without a lease for {@link Config#WRITER_CAPACITY_RESTORE_GRACE_MINUTES}, a cluster with the tag gets its configured minimum
 *   capacity back, if its minimum capacity is still the raised value, and the tag is removed afterward. A cluster whose minimum
 *   capacity was changed by hand in between keeps it, only the tag is removed. A cluster without the tag is never changed.</li>
 * </ul>
 * The grace period is kept in memory, so a restart of the service restarts it.
 */
public class WriterCapacityReconciler {
  private static final Logger logger = LogManager.getLogger();
  public static final String AUTOMATION_TAG = "writer-capacity-automation";
  public static final String RAISED_AT_TAG = "writer-capacity-raised-at";
  private static final String AUTOMATION_OFF = "off";
  private static final String AVAILABLE = "available";
  static final long CYCLE_SECONDS = 60;
  static final long NOT_AVAILABLE_WARNING_MILLIS = Duration.ofMinutes(30).toMillis();
  static final long SKIPPED_LOG_INTERVAL_MILLIS = Duration.ofHours(1).toMillis();
  private static final long LOAD_JOBS_TIMEOUT_SECONDS = 50;
  private static WriterCapacityReconciler instance;
  private final ClusterCapacityClient client;
  private final Clock clock;
  private final Map<String, Double> clusters;
  private final double raisedMinCapacity;
  private final long graceMillis;
  private final long maxLeaseMillis;
  private ScheduledExecutorService executor;
  private final Map<String, Long> withoutLeaseSince = new HashMap<>();
  private final Map<String, Long> notAvailableSince = new HashMap<>();
  private final Map<String, Long> skippedLoggedAt = new HashMap<>();
  private final Set<String> loggedLeases = new HashSet<>();
  private final Set<String> loggedExpiredLeases = new HashSet<>();
  private final Map<String, Double> raisedFloors = new ConcurrentHashMap<>();

  /**
   * @param client Reads and changes the clusters
   * @param clock The clock
   * @param clusters The clusters that may be changed, each with the minimum capacity it is restored to
   * @param raisedMinCapacity The raised minimum capacity
   * @param graceMinutes The minutes a cluster keeps the raised minimum capacity after its last lease has ended
   * @param maxLeaseHours The hours after a request at which its lease expires
   */
  public WriterCapacityReconciler(ClusterCapacityClient client, Clock clock, Map<String, Double> clusters, double raisedMinCapacity,
      int graceMinutes, int maxLeaseHours) {
    this.client = client;
    this.clock = clock;
    this.clusters = new TreeMap<>(clusters == null ? Map.of() : clusters);
    this.raisedMinCapacity = raisedMinCapacity;
    this.graceMillis = Duration.ofMinutes(graceMinutes).toMillis();
    this.maxLeaseMillis = Duration.ofHours(maxLeaseHours).toMillis();
  }

  public static synchronized WriterCapacityReconciler getInstance() {
    if (instance == null) {
      Config config = Config.instance;
      instance = new WriterCapacityReconciler(new AwsClusterCapacityClient(), Clock.systemUTC(), config.WRITER_CAPACITY_CLUSTERS,
          config.WRITER_CAPACITY_RAISED_MIN_ACU, config.WRITER_CAPACITY_RESTORE_GRACE_MINUTES, config.WRITER_CAPACITY_MAX_LEASE_HOURS);
    }
    return instance;
  }

  /**
   * Starts the cycles, one per minute. Does nothing if no cluster is configured.
   */
  public synchronized void start() {
    if (clusters.isEmpty()) {
      logger.info("WriterCapacity reconciler is off, no clusters are configured.");
      return;
    }
    if (executor != null)
      return;
    logger.info("WriterCapacity reconciler started clusters={} raisedMinCapacity={} graceMillis={} maxLeaseMillis={}", clusters,
        acu(raisedMinCapacity), graceMillis, maxLeaseMillis);
    executor = Executors.newSingleThreadScheduledExecutor();
    executor.scheduleWithFixedDelay(this::cycle, CYCLE_SECONDS, CYCLE_SECONDS, SECONDS);
  }

  private void cycle() {
    try {
      List<Job> runningJobs = JobConfigClient.getInstance().loadJobs(RUNNING).toCompletionStage().toCompletableFuture()
          .get(LOAD_JOBS_TIMEOUT_SECONDS, SECONDS);
      runCycle(runningJobs);
    }
    catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    catch (Throwable t) {
      //Without the running jobs, nothing is changed: an unknown lease must not lead to a restore
      logger.error("WriterCapacity cycle failed, retrying in the next cycle.", t);
    }
  }

  /**
   * One cycle for the provided running jobs.
   *
   * @return The number of clusters with the tag {@value #RAISED_AT_TAG} after the cycle, -1 if the clusters could not be described
   */
  synchronized int runCycle(List<Job> runningJobs) {
    long now = clock.millis();
    Leases leases = WriterCapacityLeases.fromJobs(runningJobs, now, maxLeaseMillis);
    logLeases(leases);
    Map<String, ClusterState> states;
    try {
      states = client.describe(clusters.keySet()).stream()
          .collect(Collectors.toMap(ClusterState::id, Function.identity(), (first, second) -> first));
    }
    catch (Exception e) {
      logger.error("WriterCapacity could not describe the clusters {}, retrying in the next cycle.", clusters.keySet(), e);
      return -1;
    }
    int raised = 0;
    for (String clusterId : clusters.keySet()) {
      ClusterState state = states.get(clusterId);
      if (state == null) {
        raisedFloors.remove(clusterId);
        logger.error("WriterCapacity cluster={} was not found.", clusterId);
        continue;
      }
      try {
        if (reconcile(state, leases.of(clusterId), now))
          raised++;
      }
      catch (Exception e) {
        raisedFloors.remove(clusterId);
        if (state.tags().containsKey(RAISED_AT_TAG))
          raised++;
        logger.error("WriterCapacity cycle failed for cluster={}, retrying in the next cycle.", clusterId, e);
      }
    }
    logger.info("WriterCapacity cycle clusters={} raised={} leases={}", clusters.size(), raised, leases.activeCount());
    return raised;
  }

  /**
   * The raised minimum capacity of the cluster, while the last cycle has seen an active lease and the minimum capacity at the raised
   * value, empty otherwise.
   */
  public OptionalDouble raisedFloor(String clusterId) {
    Double floor = raisedFloors.get(clusterId);
    return floor == null ? OptionalDouble.empty() : OptionalDouble.of(floor);
  }

  /**
   * @return Whether the cluster has the tag {@value #RAISED_AT_TAG} after this cycle
   */
  private boolean reconcile(ClusterState state, List<WriterCapacityLease> leases, long now) {
    String clusterId = state.id();
    boolean tagged = state.tags().containsKey(RAISED_AT_TAG);
    if (AUTOMATION_OFF.equalsIgnoreCase(state.tags().get(AUTOMATION_TAG))) {
      raisedFloors.remove(clusterId);
      withoutLeaseSince.remove(clusterId);
      Long loggedAt = skippedLoggedAt.get(clusterId);
      if (loggedAt == null || now - loggedAt >= SKIPPED_LOG_INTERVAL_MILLIS) {
        skippedLoggedAt.put(clusterId, now);
        logger.info("WriterCapacity skipped cluster={} {}={} leases={}", clusterId, AUTOMATION_TAG, AUTOMATION_OFF, leases.size());
      }
      return tagged;
    }
    skippedLoggedAt.remove(clusterId);
    Long noLeaseSince = trackWithoutLease(clusterId, tagged, leases, now);

    if (!AVAILABLE.equals(state.status())) {
      raisedFloors.remove(clusterId);
      long notAvailable = notAvailableSince.computeIfAbsent(clusterId, id -> now);
      if (now - notAvailable >= NOT_AVAILABLE_WARNING_MILLIS)
        logger.warn("WriterCapacity cluster={} status={} since {} minutes, it is left as it is until it is available.", clusterId,
            state.status(), Duration.ofMillis(now - notAvailable).toMinutes());
      if (tagged)
        logRaised(state, leases, now, noLeaseSince);
      return tagged;
    }
    notAvailableSince.remove(clusterId);

    if (state.maxCapacity() <= 0) {
      raisedFloors.remove(clusterId);
      logger.error("WriterCapacity cluster={} has no Serverless v2 scaling configuration.", clusterId);
      if (tagged)
        logRaised(state, leases, now, noLeaseSince);
      return tagged;
    }

    double target = Math.min(raisedMinCapacity, state.maxCapacity());
    if (!leases.isEmpty()) {
      if (state.minCapacity() >= target)
        raisedFloors.put(clusterId, target);
      else {
        raisedFloors.remove(clusterId);
        try {
          //The tag is set first: a raised cluster without the tag would never be restored
          if (!tagged) {
            client.addTag(state.arn(), RAISED_AT_TAG, Instant.ofEpochMilli(now).truncatedTo(ChronoUnit.SECONDS).toString());
            tagged = true;
          }
          client.setScaling(clusterId, target, state.maxCapacity());
          logger.info("WriterCapacity raise cluster={} minCapacity={}->{} maxCapacity={} leases={}", clusterId,
              acu(state.minCapacity()), acu(target), acu(state.maxCapacity()), leases.size());
        }
        catch (Exception e) {
          logChangeFailure(clusterId, e);
        }
      }
      if (tagged)
        logRaised(state, leases, now, null);
      return tagged;
    }

    raisedFloors.remove(clusterId);
    if (!tagged)
      return false;
    //Logged in every cycle, also when the restore below fails, so that a cluster that stays raised is noticed
    logRaised(state, leases, now, noLeaseSince);
    if (now - noLeaseSince < graceMillis)
      return true;
    try {
      restore(state, target);
      return false;
    }
    catch (Exception e) {
      logChangeFailure(clusterId, e);
      return true;
    }
  }

  private void restore(ClusterState state, double target) {
    String clusterId = state.id();
    double normalMinCapacity = clusters.get(clusterId);
    if (state.minCapacity() == target) {
      client.setScaling(clusterId, normalMinCapacity, state.maxCapacity());
      logger.info("WriterCapacity restore cluster={} minCapacity={}->{} maxCapacity={}", clusterId, acu(state.minCapacity()),
          acu(normalMinCapacity), acu(state.maxCapacity()));
      client.removeTag(state.arn(), RAISED_AT_TAG);
    }
    else if (state.minCapacity() == normalMinCapacity) {
      client.removeTag(state.arn(), RAISED_AT_TAG);
      logger.info("WriterCapacity removed the tag {} of cluster={}, its minCapacity={} is restored already.", RAISED_AT_TAG, clusterId,
          acu(state.minCapacity()));
    }
    else {
      client.removeTag(state.arn(), RAISED_AT_TAG);
      logger.warn("WriterCapacity cluster={} minCapacity={} left as set by hand, removed the tag {}.", clusterId,
          acu(state.minCapacity()), RAISED_AT_TAG);
    }
  }

  /**
   * Starts or keeps the time since which a cluster with the tag {@value #RAISED_AT_TAG} has had no lease.
   * The time starts only while the cluster has the tag, so a raise that another node of the service has just made gets the full grace
   * period.
   *
   * @return The time since which the cluster has had no lease, null if it has a lease or no tag
   */
  private Long trackWithoutLease(String clusterId, boolean tagged, List<WriterCapacityLease> leases, long now) {
    if (!leases.isEmpty() || !tagged) {
      withoutLeaseSince.remove(clusterId);
      return null;
    }
    return withoutLeaseSince.computeIfAbsent(clusterId, id -> now);
  }

  private void logChangeFailure(String clusterId, Exception e) {
    if (isRetryable(e))
      logger.warn("WriterCapacity could not change cluster={}, retrying in the next cycle. Reason: {}", clusterId, e.getMessage());
    else
      logger.error("WriterCapacity could not change cluster={}, retrying in the next cycle.", clusterId, e);
  }

  private void logRaised(ClusterState state, List<WriterCapacityLease> leases, long now, Long withoutLeaseSince) {
    String jobs = leases.stream()
        .map(lease -> lease.key() + "(owner=" + lease.owner() + ",process=" + lease.processType() + ",inputBytes=" + lease.inputBytes()
            + ")")
        .collect(Collectors.joining(";"));
    logRaised(state.id(), leases.size(), raisedHours(state.tags().get(RAISED_AT_TAG), now),
        withoutLeaseSince == null ? "-" : Long.toString(Duration.ofMillis(now - withoutLeaseSince).toMinutes()), jobs);
  }

  /**
   * Logs the line for a cluster with the tag {@value #RAISED_AT_TAG}, once per cycle. Package-private for the tests.
   */
  void logRaised(String clusterId, int leaseCount, String raisedHours, String minutesWithoutLease, String jobs) {
    logger.info("WriterCapacity raised cluster={} leases={} raisedHours={} minutesWithoutLease={} jobs={}", clusterId, leaseCount,
        raisedHours, minutesWithoutLease, jobs);
  }

  private void logLeases(Leases leases) {
    Set<String> activeKeys = new HashSet<>();
    leases.active().values().forEach(clusterLeases -> clusterLeases.forEach(lease -> {
      activeKeys.add(lease.key());
      if (loggedLeases.add(lease.key()))
        logger.info("WriterCapacity new lease cluster={} job={} step={} owner={} process={} inputBytes={}", lease.clusterId(),
            lease.jobId(), lease.stepId(), lease.owner(), lease.processType(), lease.inputBytes());
    }));
    loggedLeases.retainAll(activeKeys);

    Set<String> expiredKeys = new HashSet<>();
    for (WriterCapacityLease lease : leases.expired()) {
      expiredKeys.add(lease.key());
      if (loggedExpiredLeases.add(lease.key()))
        logger.warn("WriterCapacity expired lease cluster={} job={} step={} owner={} process={} requestedAt={}", lease.clusterId(),
            lease.jobId(), lease.stepId(), lease.owner(), lease.processType(), Instant.ofEpochMilli(lease.requestedAt()));
    }
    loggedExpiredLeases.retainAll(expiredKeys);
  }

  private static String raisedHours(String raisedAt, long now) {
    try {
      return String.format(Locale.ROOT, "%.1f", (now - Instant.parse(raisedAt).toEpochMilli()) / 3_600_000d);
    }
    catch (DateTimeParseException | NullPointerException e) {
      return "-";
    }
  }

  private static boolean isRetryable(Exception e) {
    return e instanceof InvalidDbClusterStateException || e instanceof SdkServiceException serviceException
        && serviceException.isThrottlingException();
  }

  private static String acu(double capacity) {
    return BigDecimal.valueOf(capacity).stripTrailingZeros().toPlainString();
  }
}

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

import static com.here.xyz.jobs.steps.execution.capacity.WriterCapacityReconciler.AUTOMATION_TAG;
import static com.here.xyz.jobs.steps.execution.capacity.WriterCapacityReconciler.RAISED_AT_TAG;
import static com.here.xyz.jobs.steps.execution.capacity.WriterCapacityTestJobs.runningImport;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.service.Config;
import io.vertx.core.json.JsonObject;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalDouble;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.rds.model.InvalidDbClusterStateException;
import software.amazon.awssdk.services.rds.model.RdsException;

class WriterCapacityReconcilerTest {
  private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
  private static final String CLUSTER = "cluster-1";
  private static final double NORMAL = 0.5;
  private static final double RAISED = 128;
  private static final double MAX = 256;
  private FakeClusters clusters;
  private MutableClock clock;
  private WriterCapacityReconciler reconciler;
  //The cluster and minutesWithoutLease of every "WriterCapacity raised" line
  private List<String> raisedLines;

  @BeforeAll
  static void initConfig() {
    WriterCapacityTestJobs.initConfig();
  }

  @BeforeEach
  void setUp() {
    clusters = new FakeClusters();
    clusters.add(CLUSTER, NORMAL, MAX);
    clock = new MutableClock(START);
    raisedLines = new ArrayList<>();
    reconciler = reconciler(Map.of(CLUSTER, NORMAL));
  }

  @Test
  void raisesAClusterWithALeaseAndTagsItFirst() {
    reconciler.runCycle(List.of(lease("job1")));
    assertEquals(List.of("addTag " + CLUSTER + " " + RAISED_AT_TAG + "=" + START, "setScaling " + CLUSTER + " 128.0-256.0"),
        clusters.calls);
    assertEquals(RAISED, clusters.get(CLUSTER).min);
  }

  @Test
  void leavesAClusterAtOrAboveTheRaisedValue() {
    clusters.get(CLUSTER).min = RAISED;
    reconciler.runCycle(List.of(lease("job1")));
    clusters.get(CLUSTER).min = 200;
    reconciler.runCycle(List.of(lease("job1")));
    assertEquals(List.of(), clusters.calls);
  }

  @Test
  void leavesAClusterThatIsNotAvailable() {
    clusters.get(CLUSTER).status = "modifying";
    reconciler.runCycle(List.of(lease("job1")));
    clock.advance(Duration.ofMinutes(31));
    reconciler.runCycle(List.of(lease("job1")));
    assertEquals(List.of(), clusters.calls);

    clusters.get(CLUSTER).status = "available";
    reconciler.runCycle(List.of(lease("job1")));
    assertEquals(1, clusters.calls.stream().filter(call -> call.startsWith("setScaling")).count());
  }

  @Test
  void restoresOnlyAfterTheGracePeriodAndRemovesTheTagAfterwards() {
    reconciler.runCycle(List.of(lease("job1")));
    clusters.calls.clear();

    reconciler.runCycle(List.of());
    clock.advance(Duration.ofMinutes(9));
    reconciler.runCycle(List.of());
    assertEquals(List.of(), clusters.calls);

    clock.advance(Duration.ofMinutes(1));
    reconciler.runCycle(List.of());
    assertEquals(List.of("setScaling " + CLUSTER + " 0.5-256.0", "removeTag " + CLUSTER + " " + RAISED_AT_TAG), clusters.calls);
    assertEquals(NORMAL, clusters.get(CLUSTER).min);
    assertFalse(clusters.get(CLUSTER).tags.containsKey(RAISED_AT_TAG));
  }

  @Test
  void aNewLeaseWithinTheGracePeriodKeepsTheRaise() {
    reconciler.runCycle(List.of(lease("job1")));
    clusters.calls.clear();
    reconciler.runCycle(List.of());
    clock.advance(Duration.ofMinutes(5));
    reconciler.runCycle(List.of(lease("job2")));
    clock.advance(Duration.ofMinutes(6));
    reconciler.runCycle(List.of());
    assertEquals(List.of(), clusters.calls);
  }

  @Test
  void neverLowersAClusterRaisedByHandWithoutTheTag() {
    clusters.get(CLUSTER).min = RAISED;
    reconciler.runCycle(List.of());
    clock.advance(Duration.ofMinutes(30));
    reconciler.runCycle(List.of());
    assertEquals(List.of(), clusters.calls);
  }

  @Test
  void keepsAMinimumChangedByHandAndRemovesOnlyTheTag() {
    reconciler.runCycle(List.of(lease("job1")));
    clusters.calls.clear();
    clusters.get(CLUSTER).min = 64;

    reconciler.runCycle(List.of());
    clock.advance(Duration.ofMinutes(10));
    reconciler.runCycle(List.of());
    clock.advance(Duration.ofMinutes(10));
    reconciler.runCycle(List.of());
    assertEquals(List.of("removeTag " + CLUSTER + " " + RAISED_AT_TAG), clusters.calls);
    assertEquals(64, clusters.get(CLUSTER).min);
  }

  @Test
  void removesTheTagOfAClusterThatIsRestoredAlready() {
    clusters.get(CLUSTER).tags.put(RAISED_AT_TAG, START.toString());
    reconciler.runCycle(List.of());
    clock.advance(Duration.ofMinutes(10));
    reconciler.runCycle(List.of());
    assertEquals(List.of("removeTag " + CLUSTER + " " + RAISED_AT_TAG), clusters.calls);
  }

  @Test
  void skipsAClusterWithTheAutomationTagOff() {
    clusters.get(CLUSTER).tags.put(AUTOMATION_TAG, "off");
    reconciler.runCycle(List.of(lease("job1")));
    clusters.get(CLUSTER).min = RAISED;
    clusters.get(CLUSTER).tags.put(RAISED_AT_TAG, START.toString());
    clock.advance(Duration.ofMinutes(30));
    reconciler.runCycle(List.of());
    clock.advance(Duration.ofMinutes(30));
    reconciler.runCycle(List.of());
    assertEquals(List.of(), clusters.calls);
  }

  @Test
  void neverLowersWhileAnotherLeaseIsActive() {
    reconciler.runCycle(List.of(lease("job1"), lease("job2")));
    clusters.calls.clear();
    //The first release finishes
    reconciler.runCycle(List.of(lease("job2")));
    clock.advance(Duration.ofMinutes(30));
    reconciler.runCycle(List.of(lease("job2")));
    assertEquals(List.of(), clusters.calls);
    assertEquals(RAISED, clusters.get(CLUSTER).min);
  }

  @Test
  void capsTheRaisedValueAtTheMaximumAndKeepsTheMaximum() {
    clusters.add("small", NORMAL, 64);
    reconciler = reconciler(Map.of("small", NORMAL));
    reconciler.runCycle(List.of(lease("job1", "small")));
    assertEquals("setScaling small 64.0-64.0", clusters.calls.get(1));

    reconciler.runCycle(List.of());
    clock.advance(Duration.ofMinutes(10));
    reconciler.runCycle(List.of());
    assertEquals("setScaling small 0.5-64.0", clusters.calls.get(2));
  }

  @Test
  void leavesAClusterThatIsNotListed() {
    clusters.add("unlisted", NORMAL, MAX);
    reconciler.runCycle(List.of(lease("job1", "unlisted")));
    assertEquals(List.of(), clusters.calls);
    assertEquals(List.of(List.of(CLUSTER)), clusters.describedIds);
  }

  @Test
  void retriesAfterAnInvalidClusterState() {
    clusters.failNextScaling = true;
    //The tag is set before the failed change, so the cluster counts as raised
    assertEquals(1, reconciler.runCycle(List.of(lease("job1"))));
    assertEquals(List.of(CLUSTER + " -"), raisedLines);
    assertEquals(NORMAL, clusters.get(CLUSTER).min);
    assertTrue(clusters.get(CLUSTER).tags.containsKey(RAISED_AT_TAG));

    clock.advance(Duration.ofMinutes(1));
    reconciler.runCycle(List.of(lease("job1")));
    assertEquals(RAISED, clusters.get(CLUSTER).min);
    //The tag keeps the time of the first attempt
    assertEquals(START.toString(), clusters.get(CLUSTER).tags.get(RAISED_AT_TAG));
    assertEquals(1, clusters.calls.stream().filter(call -> call.startsWith("addTag")).count());
  }

  @Test
  void aFailingRestoreKeepsLoggingTheRaisedCluster() {
    reconciler.runCycle(List.of(lease("job1")));
    clusters.calls.clear();
    clusters.scalingFailure = RdsException.builder().statusCode(403).message("Not authorized to perform rds:ModifyDBCluster").build();

    for (int minute = 0; minute <= 40; minute++) {
      assertEquals(1, reconciler.runCycle(List.of()), "Minute " + minute);
      clock.advance(Duration.ofMinutes(1));
    }
    assertEquals(CLUSTER + " 40", raisedLines.get(raisedLines.size() - 1));
    assertEquals(RAISED, clusters.get(CLUSTER).min);
    assertTrue(clusters.get(CLUSTER).tags.containsKey(RAISED_AT_TAG));
    assertEquals(List.of(), clusters.calls);
  }

  @Test
  void aClusterThatStaysNotAvailableKeepsLoggingTheRaisedCluster() {
    reconciler.runCycle(List.of(lease("job1")));
    clusters.calls.clear();
    clusters.get(CLUSTER).status = "modifying";

    for (int minute = 0; minute <= 40; minute++) {
      assertEquals(1, reconciler.runCycle(List.of()), "Minute " + minute);
      clock.advance(Duration.ofMinutes(1));
    }
    assertEquals(CLUSTER + " 40", raisedLines.get(raisedLines.size() - 1));
    assertEquals(List.of(), clusters.calls);

    //The grace period has passed while the cluster was not available
    clusters.get(CLUSTER).status = "available";
    assertEquals(0, reconciler.runCycle(List.of()));
    assertEquals(List.of("setScaling " + CLUSTER + " 0.5-256.0", "removeTag " + CLUSTER + " " + RAISED_AT_TAG), clusters.calls);
  }

  @Test
  void aRaiseByAnotherNodeGetsTheFullGracePeriod() {
    reconciler.runCycle(List.of());
    clock.advance(Duration.ofMinutes(30));
    reconciler.runCycle(List.of());

    //Another node of the service raises the cluster for a lease that this node has not seen
    clusters.get(CLUSTER).min = RAISED;
    clusters.get(CLUSTER).tags.put(RAISED_AT_TAG, clock.instant().toString());
    reconciler.runCycle(List.of());
    clock.advance(Duration.ofMinutes(9));
    reconciler.runCycle(List.of());
    assertEquals(List.of(), clusters.calls);

    clock.advance(Duration.ofMinutes(1));
    reconciler.runCycle(List.of());
    assertEquals("setScaling " + CLUSTER + " 0.5-256.0", clusters.calls.get(0));
  }

  @Test
  void aRestartRestartsTheGracePeriod() {
    reconciler.runCycle(List.of(lease("job1")));
    clusters.calls.clear();
    reconciler.runCycle(List.of());
    clock.advance(Duration.ofMinutes(9));
    reconciler.runCycle(List.of());

    WriterCapacityReconciler restarted = reconciler(Map.of(CLUSTER, NORMAL));
    clock.advance(Duration.ofMinutes(2));
    restarted.runCycle(List.of());
    clock.advance(Duration.ofMinutes(9));
    restarted.runCycle(List.of());
    assertEquals(List.of(), clusters.calls);

    clock.advance(Duration.ofMinutes(1));
    restarted.runCycle(List.of());
    assertEquals("setScaling " + CLUSTER + " 0.5-256.0", clusters.calls.get(0));
  }

  @Test
  void anExpiredLeaseDoesNotKeepTheRaise() {
    reconciler.runCycle(List.of(lease("job1")));
    clusters.calls.clear();
    Job expired = runningImport("job1", CLUSTER, clock.millis() - Duration.ofHours(121).toMillis());
    reconciler.runCycle(List.of(expired));
    clock.advance(Duration.ofMinutes(10));
    reconciler.runCycle(List.of(expired));
    assertEquals("setScaling " + CLUSTER + " 0.5-256.0", clusters.calls.get(0));
  }

  @Test
  void raisedFloorIsKnownWhileALeaseIsActiveAndTheMinimumIsRaised() {
    reconciler.runCycle(List.of(lease("job1")));
    //The cycle that raised the cluster has seen the previous minimum
    assertEquals(OptionalDouble.empty(), reconciler.raisedFloor(CLUSTER));
    reconciler.runCycle(List.of(lease("job1")));
    assertEquals(OptionalDouble.of(RAISED), reconciler.raisedFloor(CLUSTER));
    reconciler.runCycle(List.of());
    assertEquals(OptionalDouble.empty(), reconciler.raisedFloor(CLUSTER));
    assertEquals(OptionalDouble.empty(), reconciler.raisedFloor("unknown"));
  }

  @Test
  void settingsParseFromTheServiceConfiguration() {
    com.here.xyz.jobs.steps.Config previousStepConfig = com.here.xyz.jobs.steps.Config.instance;
    Config previousConfig = Config.instance;
    try {
      Config config = new JsonObject()
          .put("WRITER_CAPACITY_CLUSTERS", new JsonObject().put("cluster-a", 0.5).put("cluster-b", 10))
          .put("WRITER_CAPACITY_RAISED_MIN_ACU", 16)
          .mapTo(Config.class);
      assertEquals(Map.of("cluster-a", 0.5, "cluster-b", 10d), config.WRITER_CAPACITY_CLUSTERS);
      assertEquals(16, config.WRITER_CAPACITY_RAISED_MIN_ACU);
      assertEquals(10, config.WRITER_CAPACITY_RESTORE_GRACE_MINUTES);
      assertEquals(120, config.WRITER_CAPACITY_MAX_LEASE_HOURS);
      assertNull(new JsonObject().mapTo(Config.class).WRITER_CAPACITY_CLUSTERS);
    }
    finally {
      Config.instance = previousConfig;
      com.here.xyz.jobs.steps.Config.instance = previousStepConfig;
    }
  }

  private WriterCapacityReconciler reconciler(Map<String, Double> listedClusters) {
    return new WriterCapacityReconciler(clusters, clock, listedClusters, RAISED, 10, 120) {
      @Override
      void logRaised(String clusterId, int leaseCount, String raisedHours, String minutesWithoutLease, String jobs) {
        raisedLines.add(clusterId + " " + minutesWithoutLease);
        super.logRaised(clusterId, leaseCount, raisedHours, minutesWithoutLease, jobs);
      }
    };
  }

  private Job lease(String jobId) {
    return lease(jobId, CLUSTER);
  }

  private Job lease(String jobId, String clusterId) {
    return runningImport(jobId, clusterId, clock.millis());
  }

  private static class FakeCluster {
    final String id;
    String status = "available";
    double min;
    final double max;
    final Map<String, String> tags = new HashMap<>();

    FakeCluster(String id, double min, double max) {
      this.id = id;
      this.min = min;
      this.max = max;
    }
  }

  /**
   * Records the calls and applies them to the clusters.
   */
  private static class FakeClusters implements ClusterCapacityClient {
    final Map<String, FakeCluster> clusters = new LinkedHashMap<>();
    final List<String> calls = new ArrayList<>();
    final List<List<String>> describedIds = new ArrayList<>();
    boolean failNextScaling;
    RuntimeException scalingFailure;

    void add(String id, double min, double max) {
      clusters.put(id, new FakeCluster(id, min, max));
    }

    FakeCluster get(String id) {
      return clusters.get(id);
    }

    @Override
    public List<ClusterState> describe(Collection<String> clusterIds) {
      describedIds.add(List.copyOf(clusterIds));
      return clusterIds.stream()
          .filter(clusters::containsKey)
          .map(clusters::get)
          .map(cluster -> new ClusterState(cluster.id, "arn:" + cluster.id, cluster.status, cluster.min, cluster.max,
              Map.copyOf(cluster.tags)))
          .toList();
    }

    @Override
    public void setScaling(String clusterId, double minCapacity, double maxCapacity) {
      if (scalingFailure != null)
        throw scalingFailure;
      if (failNextScaling) {
        failNextScaling = false;
        throw InvalidDbClusterStateException.builder().message("The cluster is being modified").build();
      }
      calls.add("setScaling " + clusterId + " " + minCapacity + "-" + maxCapacity);
      clusters.get(clusterId).min = minCapacity;
    }

    @Override
    public void addTag(String clusterArn, String key, String value) {
      calls.add("addTag " + id(clusterArn) + " " + key + "=" + value);
      clusters.get(id(clusterArn)).tags.put(key, value);
    }

    @Override
    public void removeTag(String clusterArn, String key) {
      calls.add("removeTag " + id(clusterArn) + " " + key);
      clusters.get(id(clusterArn)).tags.remove(key);
    }

    private static String id(String arn) {
      return arn.substring("arn:".length());
    }
  }

  private static class MutableClock extends Clock {
    private Instant instant;

    MutableClock(Instant instant) {
      this.instant = instant;
    }

    void advance(Duration duration) {
      instant = instant.plus(duration);
    }

    @Override
    public Instant instant() {
      return instant;
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }
  }
}

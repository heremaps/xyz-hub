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

package com.here.xyz.jobs.steps.execution.db;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.cloudwatch.CloudWatchClient;
import software.amazon.awssdk.services.cloudwatch.model.Dimension;
import software.amazon.awssdk.services.cloudwatch.model.GetMetricDataRequest;
import software.amazon.awssdk.services.cloudwatch.model.GetMetricDataResponse;
import software.amazon.awssdk.services.cloudwatch.model.MetricDataQuery;
import software.amazon.awssdk.services.cloudwatch.model.MetricDataResult;

class WriterCapacityMetricTest {
  private static final Instant NOW = Instant.parse("2026-01-01T12:00:00Z");

  @Test
  void takesTheLatestPoint() {
    StubCloudWatch cloudWatch = new StubCloudWatch(request -> response(
        MetricDataResult.builder()
            .timestamps(NOW.minusSeconds(120), NOW.minusSeconds(60), NOW.minusSeconds(180))
            .values(64d, 128d, 32d)
            .build()));
    assertEquals(128, new WriterCapacityMetric(cloudWatch, clockAt(NOW)).read("cluster-1"));
  }

  @Test
  void noPointIsUnknown() {
    StubCloudWatch cloudWatch = new StubCloudWatch(request -> response(MetricDataResult.builder().build()));
    assertEquals(-1, new WriterCapacityMetric(cloudWatch, clockAt(NOW)).read("cluster-1"));
  }

  @Test
  void failureIsUnknown() {
    StubCloudWatch cloudWatch = new StubCloudWatch(request -> {
      throw new IllegalStateException("CloudWatch is not reachable");
    });
    assertEquals(-1, new WriterCapacityMetric(cloudWatch, clockAt(NOW)).read("cluster-1"));
  }

  @Test
  void valueIsKeptForOneMinutePerCluster() {
    StubCloudWatch cloudWatch = new StubCloudWatch(request -> response(
        MetricDataResult.builder().timestamps(NOW).values(16d).build()));
    MutableClock clock = new MutableClock(NOW);
    WriterCapacityMetric metric = new WriterCapacityMetric(cloudWatch, clock);

    metric.read("cluster-1");
    clock.advance(Duration.ofSeconds(59));
    metric.read("cluster-1");
    assertEquals(1, cloudWatch.requests.size());

    metric.read("cluster-2");
    assertEquals(2, cloudWatch.requests.size());

    clock.advance(Duration.ofSeconds(1));
    metric.read("cluster-1");
    assertEquals(3, cloudWatch.requests.size());
  }

  @Test
  void readsTheMinimumCapacityOfTheWriterPerMinute() {
    StubCloudWatch cloudWatch = new StubCloudWatch(request -> response(MetricDataResult.builder().build()));
    new WriterCapacityMetric(cloudWatch, clockAt(NOW)).read("cluster-1");

    GetMetricDataRequest request = cloudWatch.requests.get(0);
    assertEquals(1, request.metricDataQueries().size());
    MetricDataQuery query = request.metricDataQueries().get(0);
    assertEquals("AWS/RDS", query.metricStat().metric().namespace());
    assertEquals("ServerlessDatabaseCapacity", query.metricStat().metric().metricName());
    assertEquals(Map.of("DBClusterIdentifier", "cluster-1", "Role", "WRITER"), query.metricStat().metric().dimensions().stream()
        .collect(Collectors.toMap(Dimension::name, Dimension::value)));
    assertEquals("Minimum", query.metricStat().stat());
    assertEquals(60, query.metricStat().period());
    assertEquals(NOW, request.endTime());
    assertEquals(NOW.minusSeconds(300), request.startTime());
  }

  private static GetMetricDataResponse response(MetricDataResult result) {
    return GetMetricDataResponse.builder().metricDataResults(result).build();
  }

  private static Clock clockAt(Instant instant) {
    return Clock.fixed(instant, ZoneOffset.UTC);
  }

  private static class StubCloudWatch implements CloudWatchClient {
    private final Function<GetMetricDataRequest, GetMetricDataResponse> handler;
    private final List<GetMetricDataRequest> requests = new ArrayList<>();

    StubCloudWatch(Function<GetMetricDataRequest, GetMetricDataResponse> handler) {
      this.handler = handler;
    }

    @Override
    public GetMetricDataResponse getMetricData(GetMetricDataRequest request) {
      requests.add(request);
      return handler.apply(request);
    }

    @Override
    public String serviceName() {
      return "monitoring";
    }

    @Override
    public void close() {}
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
    public ZoneOffset getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(java.time.ZoneId zone) {
      return this;
    }
  }
}

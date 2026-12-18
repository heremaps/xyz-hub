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

import com.here.xyz.jobs.util.AwsClientFactory;
import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import software.amazon.awssdk.services.cloudwatch.CloudWatchClient;
import software.amazon.awssdk.services.cloudwatch.model.Dimension;
import software.amazon.awssdk.services.cloudwatch.model.GetMetricDataRequest;
import software.amazon.awssdk.services.cloudwatch.model.Metric;
import software.amazon.awssdk.services.cloudwatch.model.MetricDataQuery;
import software.amazon.awssdk.services.cloudwatch.model.MetricDataResult;
import software.amazon.awssdk.services.cloudwatch.model.MetricStat;

/**
 * Reads the current capacity of the writer of an Aurora Serverless v2 cluster from CloudWatch (metric {@code ServerlessDatabaseCapacity}
 * of the namespace {@code AWS/RDS}, role WRITER, the minimum per minute). The latest value of the last 5 minutes is taken.
 * A value is kept for 60 seconds per cluster.
 */
public class WriterCapacityMetric {
  private static final Logger logger = LogManager.getLogger();
  static final long CACHE_MILLIS = 60_000;
  static final int PERIOD_SECONDS = 60;
  private static final long RANGE_SECONDS = 5 * 60;
  private static WriterCapacityMetric instance;
  private final CloudWatchClient cloudWatchClient;
  private final Clock clock;
  private final Map<String, Reading> readings = new ConcurrentHashMap<>();

  public WriterCapacityMetric(CloudWatchClient cloudWatchClient, Clock clock) {
    this.cloudWatchClient = cloudWatchClient;
    this.clock = clock;
  }

  public static synchronized WriterCapacityMetric getInstance() {
    if (instance == null)
      instance = new WriterCapacityMetric(AwsClientFactory.cloudwatchClient(), Clock.systemUTC());
    return instance;
  }

  /**
   * @param clusterId The ID of the RDS cluster
   * @return The current capacity (in ACUs) of the cluster's writer, -1 if it is unknown
   */
  public static double currentWriterUnits(String clusterId) {
    return getInstance().read(clusterId);
  }

  /**
   * @param clusterId The ID of the RDS cluster
   * @return The current capacity (in ACUs) of the cluster's writer, -1 if it is unknown
   */
  public double read(String clusterId) {
    long now = clock.millis();
    Reading reading = readings.get(clusterId);
    if (reading == null || now - reading.readAt() >= CACHE_MILLIS) {
      reading = new Reading(load(clusterId), now);
      readings.put(clusterId, reading);
    }
    return reading.units();
  }

  private double load(String clusterId) {
    try {
      Metric metric = Metric.builder()
          .namespace("AWS/RDS")
          .metricName("ServerlessDatabaseCapacity")
          .dimensions(dimension("DBClusterIdentifier", clusterId), dimension("Role", "WRITER"))
          .build();
      MetricDataQuery query = MetricDataQuery.builder()
          .id("capacity")
          .metricStat(MetricStat.builder().metric(metric).period(PERIOD_SECONDS).stat("Minimum").build())
          .returnData(true)
          .build();
      Instant end = clock.instant();
      return cloudWatchClient.getMetricData(GetMetricDataRequest.builder()
              .metricDataQueries(query)
              .startTime(end.minusSeconds(RANGE_SECONDS))
              .endTime(end)
              .build())
          .metricDataResults().stream()
          .flatMap(result -> points(result).stream())
          .max(Comparator.comparing(Point::timestamp))
          .map(Point::value)
          .orElse(-1d);
    }
    catch (Exception e) {
      logger.warn("Could not read the writer capacity of cluster {}.", clusterId, e);
      return -1;
    }
  }

  private static List<Point> points(MetricDataResult result) {
    int points = Math.min(result.values().size(), result.timestamps().size());
    return IntStream.range(0, points)
        .mapToObj(i -> new Point(result.values().get(i), result.timestamps().get(i)))
        .toList();
  }

  private static Dimension dimension(String name, String value) {
    return Dimension.builder().name(name).value(value).build();
  }

  private record Point(double value, Instant timestamp) {}

  private record Reading(double units, long readAt) {}
}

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

package com.here.xyz.hub.util.metrics.net;

import static com.here.xyz.hub.util.metrics.base.Metric.MetricUnit.BYTES;
import static com.here.xyz.hub.util.metrics.base.Metric.MetricUnit.MILLISECONDS;
import static com.here.xyz.hub.util.metrics.net.ConnectionMetrics.REDIS;
import static com.here.xyz.hub.util.metrics.net.ConnectionMetrics.REMOTE_HUB;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.hub.Config;
import com.here.xyz.hub.Service;
import com.here.xyz.hub.util.HttpClients;
import com.here.xyz.hub.util.metrics.base.AggregatingMetric;
import com.here.xyz.hub.util.metrics.base.AggregatingMetric.AggregatedValues;
import com.here.xyz.hub.util.metrics.base.AttributedMetricCollection;
import com.here.xyz.hub.util.metrics.base.AttributedMetricCollection.Attribute;
import com.here.xyz.hub.util.metrics.base.Metric;
import com.here.xyz.hub.util.metrics.base.Metric.MetricUnit;
import com.here.xyz.hub.util.metrics.net.ConnectionMetrics.HubHttpClientMetrics;
import com.here.xyz.hub.util.metrics.net.ConnectionMetrics.HubTCPMetrics;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.PoolOptions;
import io.vertx.core.http.RequestOptions;
import io.vertx.core.metrics.MetricsOptions;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetClientOptions;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetSocket;
import java.lang.reflect.Field;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Pins the connection metrics of {@link ConnectionMetrics} as Vert.x 4.5 reports them for an HTTP client created like the one of
 * HTTPFunctionClient (target REMOTE_HUB) and a NetClient (target REDIS). The CloudWatch publishers are not created, the test assigns
 * the metric fields directly.
 */
class ConnectionMetricsTest {

  private static final int MAX_GLOBAL_HTTP_CLIENT_CONNECTIONS = 10;

  private static Config previousConfiguration;
  private static Vertx serverVertx;
  private static Vertx vertx;
  private static HttpServer httpServer;
  private static NetServer redisServer;
  private static HttpClient httpClient;
  private static NetClient netClient;
  private static volatile Promise<Void> slowRequestReceived;

  private static ExposedAggregatingMetric queueingTime;
  private static ExposedCollection readBytes;
  private static ExposedCollection writtenBytes;
  private static ExposedCollection requestLatency;

  @BeforeAll
  static void setUpAll() throws Exception {
    serverVertx = Vertx.vertx();
    httpServer = await(serverVertx.createHttpServer().requestHandler(req -> {
      if (req.path().equals("/slow")) {
        if (slowRequestReceived != null)
          slowRequestReceived.tryComplete();
        serverVertx.setTimer(300, t -> req.response().end("slow"));
      }
      else
        req.response().end("fast");
    }).listen(0, "localhost"));
    //Fake Redis: answers every received chunk with a simple string
    redisServer = await(serverVertx.createNetServer().connectHandler(socket -> socket.handler(data -> socket.write("+PONG\r\n")))
        .listen(0, "localhost"));

    previousConfiguration = Service.configuration;
    Config config = new Config();
    config.XYZ_HUB_REMOTE_SERVICE_URLS = "http://localhost:" + httpServer.actualPort();
    config.XYZ_HUB_REDIS_URI = "redis://localhost:" + redisServer.actualPort();
    config.MAX_GLOBAL_HTTP_CLIENT_CONNECTIONS = MAX_GLOBAL_HTTP_CLIENT_CONNECTIONS;
    Service.configuration = config;
    ConnectionMetrics.initialize();

    //The names used in ConnectionMetrics#startConnectionMetricPublishers
    ConnectionMetrics.httpClientQueueingTime = queueingTime = new ExposedAggregatingMetric("HttpClientQueueingTime", MILLISECONDS);
    ConnectionMetrics.tcpReadBytes = readBytes = new ExposedCollection(ConnectionMetrics.TCP_READ_BYTES_METRIC_NAME, BYTES);
    ConnectionMetrics.tcpWrittenBytes = writtenBytes = new ExposedCollection(ConnectionMetrics.TCP_WRITTEN_BYTES_METRIC_NAME, BYTES);
    ConnectionMetrics.httpRequestLatency = requestLatency = new ExposedCollection(ConnectionMetrics.HTTP_REQUEST_LATENCY_METRIC_NAME,
        MILLISECONDS);

    vertx = Vertx.builder()
        .with(new VertxOptions().setMetricsOptions(new MetricsOptions().setEnabled(true)))
        .withMetrics(new ConnectionMetrics.HubMetricsFactory())
        .build();
    //Creation as in HTTPFunctionClient
    httpClient = HttpClients.create(vertx, new HttpClientOptions()
            .setTcpKeepAlive(config.HTTP_CLIENT_TCP_KEEPALIVE)
            .setIdleTimeout(config.HTTP_CLIENT_IDLE_TIMEOUT)
            .setTcpQuickAck(true)
            .setTcpFastOpen(true)
            .setPipelining(config.HTTP_CLIENT_PIPELINING),
        new PoolOptions().setHttp1MaxSize(1).setHttp2MaxSize(1));
    //Options as in RedisCacheClient
    netClient = vertx.createNetClient(new NetClientOptions()
        .setHostnameVerificationAlgorithm("")
        .setTcpKeepAlive(true)
        .setIdleTimeout(30)
        .setConnectTimeout(2000));
  }

  @AfterAll
  static void tearDownAll() throws Exception {
    ConnectionMetrics.httpClientQueueingTime = null;
    ConnectionMetrics.tcpReadBytes = null;
    ConnectionMetrics.tcpWrittenBytes = null;
    ConnectionMetrics.httpRequestLatency = null;
    await(vertx.close());
    await(serverVertx.close());
    Service.configuration = previousConfiguration;
  }

  @BeforeEach
  void resetCounters() {
    Stream.of(HubTCPMetrics.currentConnections, HubTCPMetrics.newConnections, HubTCPMetrics.exceptionCount,
        ConnectionMetrics.HubClientMetrics.resetHttpRequests, ConnectionMetrics.HubClientMetrics.httpRequestsInflight,
        ConnectionMetrics.HubClientMetrics.httpRequests, HubHttpClientMetrics.endpointsConnected).forEach(Map::clear);
  }

  @Test
  void metricNames() {
    List<String> names = Stream.of(queueingTime, new CurrentTcpConnections(), new NewTcpConnections(), new TcpErrors(), readBytes,
            writtenBytes, new ResetHttpRequests(), requestLatency, new HttpRequests(), new HttpRequestsInflight(),
            new HttpPoolUtilization())
        .map(Metric::getName).collect(Collectors.toList());
    assertEquals(List.of("HttpClientQueueingTime", "CurrentTcpConnections", "NewTcpConnections", "TcpErrors", "TcpReadBytes",
        "TcpWrittenBytes", "ResetHttpRequests", "HttpRequestLatency", "HttpRequests", "HttpRequestsInflight",
        "HttpPoolUtilization"), names);
  }

  @Test
  void httpAndRedisConnectionMetrics() throws Exception {
    //Discard values of earlier runs
    queueingTime.values();
    readBytes.values();
    writtenBytes.values();
    requestLatency.values();

    //3 sequential requests
    for (int i = 0; i < 3; i++)
      assertEquals("fast", await(get("/fast")));

    //2 concurrent requests, the pool has a single connection, so one of them is queued
    Future<String> first = get("/slow");
    Future<String> second = get("/slow");
    assertEquals("slow", await(first));
    assertEquals("slow", await(second));
    awaitCondition(() -> inflight(REMOTE_HUB) == 0);
    Map<String, Double> poolUtilizationWhileConnected = singleValues(new HttpPoolUtilization().gatherValues());

    //1 request reset after the server received it
    slowRequestReceived = Promise.promise();
    HttpClientRequest resetRequest = await(httpClient.request(new RequestOptions().setMethod(HttpMethod.GET)
        .setAbsoluteURI(baseUrl() + "/slow")));
    await(resetRequest.sendHead());
    await(slowRequestReceived.future());
    resetRequest.reset();

    //Connect, write, read and close the fake Redis
    NetSocket socket = await(netClient.connect(redisServer.actualPort(), "localhost"));
    Promise<Buffer> reply = Promise.promise();
    socket.handler(reply::tryComplete);
    await(socket.write("PING\r\n"));
    assertEquals("+PONG\r\n", await(reply.future()).toString());
    await(socket.close());

    awaitCondition(() -> count(HubTCPMetrics.currentConnections, REMOTE_HUB) == 0 && count(HubTCPMetrics.currentConnections, REDIS) == 0
        && inflight(REMOTE_HUB) == 0 && count(HubHttpClientMetrics.endpointsConnected, REMOTE_HUB) == 0);

    Map<String, Object> observed = new TreeMap<>();
    observed.put("poolUtilizationWhileConnected", poolUtilizationWhileConnected);
    observed.put("currentTcpConnections", singleValues(new CurrentTcpConnections().gatherValues()));
    observed.put("newTcpConnections", singleValues(new NewTcpConnections().gatherValues()));
    observed.put("tcpErrors", singleValues(new TcpErrors().gatherValues()));
    observed.put("resetHttpRequests", singleValues(new ResetHttpRequests().gatherValues()));
    observed.put("httpRequests", singleValues(new HttpRequests().gatherValues()));
    observed.put("httpRequestsInflight", singleValues(new HttpRequestsInflight().gatherValues()));
    observed.put("poolUtilizationAtTheEnd", singleValues(new HttpPoolUtilization().gatherValues()));
    observed.put("httpRequestLatencySamples", sampleCounts(requestLatency.values()));
    AggregatedValues queueing = queueingTime.values();
    observed.put("httpClientQueueingTimeSamples", queueing == null ? 0d : queueing.sampleCount);
    Map<String, AggregatedValues> read = byTarget(readBytes.values());
    Map<String, AggregatedValues> written = byTarget(writtenBytes.values());
    observed.put("tcpReadBytesTargets", read.keySet());
    observed.put("tcpWrittenBytesTargets", written.keySet());
    //The exact byte counts are recorded in characterization-4.5.md only
    System.out.println("ConnectionMetricsTest observed: " + observed + ", read bytes: " + describe(read) + ", written bytes: "
        + describe(written));

    Map<String, Object> expected = new TreeMap<>();
    expected.put("poolUtilizationWhileConnected", Map.of(REMOTE_HUB, 10d));
    expected.put("currentTcpConnections", Map.of(REMOTE_HUB, 0d, REDIS, 0d));
    expected.put("newTcpConnections", Map.of(REMOTE_HUB, 1d, REDIS, 1d));
    expected.put("tcpErrors", Map.of());
    expected.put("resetHttpRequests", Map.of(REMOTE_HUB, 1d));
    expected.put("httpRequests", Map.of(REMOTE_HUB, 6d));
    expected.put("httpRequestsInflight", Map.of(REMOTE_HUB, 0d));
    expected.put("poolUtilizationAtTheEnd", Map.of(REMOTE_HUB, 0d));
    expected.put("httpRequestLatencySamples", Map.of(REMOTE_HUB, 5d));
    expected.put("httpClientQueueingTimeSamples", 6d);
    expected.put("tcpReadBytesTargets", new TreeSet<>(Set.of(REMOTE_HUB, REDIS)));
    //The HTTP/1 client connection counts only content bytes as written TCP bytes, and the GET requests have no body
    expected.put("tcpWrittenBytesTargets", new TreeSet<>(Set.of(REDIS)));
    assertEquals(expected, observed);

    assertTrue(read.get(REMOTE_HUB).sum > 0, "read bytes of " + REMOTE_HUB);
    assertTrue(read.get(REDIS).sum > 0, "read bytes of " + REDIS);
    assertTrue(written.get(REDIS).sum > 0, "written bytes of " + REDIS);
  }

  private static String baseUrl() {
    return "http://localhost:" + httpServer.actualPort();
  }

  private static Future<String> get(String path) {
    return httpClient.request(new RequestOptions().setMethod(HttpMethod.GET).setAbsoluteURI(baseUrl() + path))
        .compose(HttpClientRequest::send)
        .compose(res -> res.body())
        .map(Buffer::toString);
  }

  private static long count(Map<String, LongAdder> counters, String target) {
    return counters.containsKey(target) ? counters.get(target).sum() : 0;
  }

  private static long inflight(String target) {
    return count(ConnectionMetrics.HubClientMetrics.httpRequestsInflight, target);
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }

  private static void awaitCondition(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "Condition not reached. Current connections: " + HubTCPMetrics.currentConnections
          + ", in flight: " + ConnectionMetrics.HubClientMetrics.httpRequestsInflight + ", endpoints: "
          + HubHttpClientMetrics.endpointsConnected);
      Thread.sleep(10);
    }
  }

  private static <V> Map<String, V> byTarget(Map<Collection<Attribute>, V> values) {
    Map<String, V> result = new TreeMap<>();
    values.forEach((attributes, value) -> {
      assertEquals(1, attributes.size(), "attributes per value");
      Attribute attribute = attributes.iterator().next();
      assertEquals(ConnectionMetrics.TARGET, field(attribute, "key"));
      result.put((String) field(attribute, "value"), value);
    });
    return result;
  }

  private static Map<String, Double> singleValues(Map<Collection<Attribute>, Collection<Double>> values) {
    Map<String, Double> result = new TreeMap<>();
    byTarget(values).forEach((target, value) -> {
      assertEquals(1, value.size(), "values per target");
      result.put(target, value.iterator().next());
    });
    return result;
  }

  private static Map<String, Double> sampleCounts(Map<Collection<Attribute>, AggregatedValues> values) {
    Map<String, Double> result = new TreeMap<>();
    byTarget(values).forEach((target, value) -> result.put(target, value.sampleCount));
    return result;
  }

  private static String describe(Map<String, AggregatedValues> values) {
    return values.entrySet().stream().map(e -> e.getKey() + "={sum=" + e.getValue().sum + ", samples=" + e.getValue().sampleCount
        + ", min=" + e.getValue().minimum + ", max=" + e.getValue().maximum + "}").collect(Collectors.joining(", ", "{", "}"));
  }

  private static Object field(Attribute attribute, String name) {
    try {
      Field field = Attribute.class.getDeclaredField(name);
      field.setAccessible(true);
      return field.get(attribute);
    }
    catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static class ExposedCollection extends AttributedMetricCollection<AggregatedValues> {
    ExposedCollection(String metricName, MetricUnit unit) {
      super(metricName, unit);
    }

    Map<Collection<Attribute>, AggregatedValues> values() {
      return gatherValues();
    }
  }

  private static class ExposedAggregatingMetric extends AggregatingMetric {
    ExposedAggregatingMetric(String metricName, MetricUnit unit) {
      super(metricName, unit);
    }

    AggregatedValues values() {
      return gatherValues();
    }
  }
}

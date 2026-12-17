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

package com.here.xyz.hub.connectors;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.here.xyz.hub.Config;
import com.here.xyz.hub.Service;
import com.here.xyz.hub.util.HttpClients;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.dns.AddressResolverOptions;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.PoolOptions;
import io.vertx.core.http.RequestOptions;
import io.vertx.ext.web.client.WebClient;
import io.vertx.ext.web.client.WebClientOptions;
import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Pins how the HTTP clients of the Hub (HTTPFunctionClient#httpClient and Service#webClient) resolve host names with Vert.x 4.5:
 * every new connection resolves the host name again, so connections of the same pool can point to different addresses. Also pins the
 * cap of the connection pool.
 */
class HttpClientDnsTest {

  private static final String HOST = "vx5-dns.test";
  //The hosts file is read again on every lookup that happens later than this period after the previous read
  private static final int HOSTS_REFRESH_PERIOD = 100;

  @TempDir
  static File tempDir;

  private static File hostsFile;
  private static Vertx vertx;
  private static HttpServer server1;
  private static HttpServer server2;
  private static String secondAddress;
  private static int port;
  private static final AtomicInteger openConnections = new AtomicInteger();
  private static final AtomicInteger maxOpenConnections = new AtomicInteger();

  private final List<HttpClient> httpClients = new ArrayList<>();
  private final List<WebClient> webClients = new ArrayList<>();

  @BeforeAll
  static void setUpAll() throws Exception {
    hostsFile = new File(tempDir, "hosts");
    mapHostTo("127.0.0.1");
    vertx = Vertx.vertx(new VertxOptions().setAddressResolverOptions(new AddressResolverOptions()
        .setHostsPath(hostsFile.getAbsolutePath())
        .setHostsRefreshPeriod(HOSTS_REFRESH_PERIOD)));

    server1 = await(createServer("first").listen(0, "127.0.0.1"));
    port = server1.actualPort();
    //The second loopback address: 127.0.0.2 where the whole 127/8 is loopback (Linux), else ::1 (e.g. macOS). An IPv4 address
    //also works where the resolver only asks for A records (no IPv6 on a non-loopback interface, as on CI runners)
    for (String address : List.of("127.0.0.2", "::1")) {
      try {
        server2 = await(createServer("second").listen(port, address));
        secondAddress = address;
        break;
      }
      catch (Exception e) {
        //Not available here, try the next one
      }
    }
  }

  private static void assumeSecondAddress() {
    assumeTrue(server2 != null, "No second loopback address available");
  }

  @AfterAll
  static void tearDownAll() throws Exception {
    await(vertx.close());
  }

  @BeforeEach
  void setUp() throws Exception {
    mapHostTo("127.0.0.1");
    awaitCondition(() -> openConnections.get() == 0);
    maxOpenConnections.set(0);
  }

  private static HttpServer createServer(String label) {
    return vertx.createHttpServer()
        .connectionHandler(connection -> {
          maxOpenConnections.accumulateAndGet(openConnections.incrementAndGet(), Math::max);
          connection.closeHandler(v -> openConnections.decrementAndGet());
        })
        .requestHandler(req -> {
          if (req.path().equals("/slow"))
            vertx.setTimer(300, t -> req.response().end(label));
          else
            req.response().end(label);
        });
  }

  private HttpClient createHttpClient(int maxPoolSize) {
    Config configuration = new Config();
    //Creation as in HTTPFunctionClient
    HttpClient httpClient = HttpClients.create(vertx, new HttpClientOptions()
            .setTcpKeepAlive(configuration.HTTP_CLIENT_TCP_KEEPALIVE)
            .setIdleTimeout(configuration.HTTP_CLIENT_IDLE_TIMEOUT)
            .setTcpQuickAck(true)
            .setTcpFastOpen(true)
            .setPipelining(configuration.HTTP_CLIENT_PIPELINING),
        new PoolOptions().setHttp1MaxSize(maxPoolSize).setHttp2MaxSize(maxPoolSize));
    httpClients.add(httpClient);
    return httpClient;
  }

  private WebClient createWebClient() {
    Config configuration = new Config();
    //Creation as in Service
    WebClient webClient = HttpClients.createWebClient(vertx, new WebClientOptions()
        .setUserAgent(Service.XYZ_HUB_USER_AGENT)
        .setTcpKeepAlive(configuration.HTTP_CLIENT_TCP_KEEPALIVE)
        .setIdleTimeout(configuration.HTTP_CLIENT_IDLE_TIMEOUT)
        .setTcpQuickAck(true)
        .setTcpFastOpen(true)
        .setPipelining(configuration.HTTP_CLIENT_PIPELINING));
    webClients.add(webClient);
    return webClient;
  }

  @AfterEach
  void closeClients() throws Exception {
    for (HttpClient client : httpClients)
      await(client.close());
    webClients.forEach(WebClient::close);
  }

  private static void mapHostTo(String address) throws Exception {
    Files.writeString(hostsFile.toPath(), address + " " + HOST + "\n");
    //Make sure the next lookup reads the hosts file again
    Thread.sleep(2L * HOSTS_REFRESH_PERIOD);
  }

  private static String absoluteUri(String path) {
    return "http://" + HOST + ":" + port + path;
  }

  private static Future<String> get(HttpClient client, String path, boolean closeConnection) {
    RequestOptions options = new RequestOptions().setMethod(HttpMethod.GET).setAbsoluteURI(absoluteUri(path));
    if (closeConnection)
      options.putHeader("Connection", "close");
    return client.request(options)
        .compose(HttpClientRequest::send)
        .compose(res -> res.body())
        .map(Buffer::toString);
  }

  private static Future<String> get(WebClient client, String path) {
    return client.getAbs(absoluteUri(path)).putHeader("Connection", "close").send().map(res -> res.bodyAsString());
  }

  @Test
  void httpClientResolvesEveryNewConnection() throws Exception {
    assumeSecondAddress();
    HttpClient client = createHttpClient(2);

    assertEquals("first", await(get(client, "/", true)));
    awaitCondition(() -> openConnections.get() == 0);

    mapHostTo(secondAddress);
    assertEquals("second", await(get(client, "/", true)));
  }

  @Test
  void webClientResolvesEveryNewConnection() throws Exception {
    assumeSecondAddress();
    WebClient client = createWebClient();

    assertEquals("first", await(get(client, "/")));
    awaitCondition(() -> openConnections.get() == 0);

    mapHostTo(secondAddress);
    assertEquals("second", await(get(client, "/")));
  }

  @Test
  void connectionsOfOnePoolPointToDifferentAddresses() throws Exception {
    assumeSecondAddress();
    HttpClient client = createHttpClient(2);

    //Keep the first connection open while the host name points to another address
    Future<String> first = get(client, "/slow", false);
    awaitCondition(() -> openConnections.get() == 1);
    mapHostTo(secondAddress);
    Future<String> second = get(client, "/slow", false);

    assertEquals("first", await(first));
    assertEquals("second", await(second));
    assertEquals(2, maxOpenConnections.get());
  }

  @Test
  void poolCapIsKept() throws Exception {
    HttpClient client = createHttpClient(2);

    List<Future<String>> responses = new ArrayList<>();
    for (int i = 0; i < 4; i++)
      responses.add(get(client, "/slow", false));
    for (Future<String> response : responses)
      assertEquals("first", await(response));

    assertEquals(2, maxOpenConnections.get(), "concurrent server connections");
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }

  private static void awaitCondition(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "Condition not reached, open server connections: " + openConnections.get());
      Thread.sleep(10);
    }
  }
}

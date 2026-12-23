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

package com.here.xyz.util.service.logging;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Vertx;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.HttpVersion;
import io.vertx.core.http.RequestOptions;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import java.lang.reflect.Method;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Pins the diagnostic LogUtil#isOnEventLoopOfRequest and the protocol label of LogUtil#responseToLogEntry as observed with
 * Vert.x 4.5, for requests passing a vertx-web Router.
 */
class LogUtilEventLoopTest {

  private static final AtomicReference<Observed> observed = new AtomicReference<>();

  private static Vertx vertx;
  private static HttpServer server;

  private record Observed(Boolean onEventLoopInHandler, Boolean onEventLoopInBlockingCode, String logEntry) {}

  @BeforeAll
  static void setUpAll() throws Exception {
    vertx = Vertx.vertx();
    Method isOnEventLoopOfRequest = LogUtil.class.getDeclaredMethod("isOnEventLoopOfRequest", RoutingContext.class);
    isOnEventLoopOfRequest.setAccessible(true);

    Router router = Router.router(vertx);
    router.route("/log").handler(ctx -> {
      try {
        Boolean inHandler = (Boolean) isOnEventLoopOfRequest.invoke(null, ctx);
        vertx.executeBlocking(() -> (Boolean) isOnEventLoopOfRequest.invoke(null, ctx))
            .onComplete(ar -> {
              ctx.response().setStatusCode(200);
              observed.set(new Observed(inHandler, ar.result(), LogUtil.responseToLogEntry(ctx)));
              ctx.response().end();
            });
      }
      catch (Exception e) {
        ctx.fail(e);
      }
    });

    server = vertx.createHttpServer(new HttpServerOptions().setHttp2ClearTextEnabled(true)).requestHandler(router)
        .listen(0, "127.0.0.1").toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }

  @AfterAll
  static void tearDownAll() throws Exception {
    vertx.close().toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }

  private static Observed request(HttpClientOptions options, HttpVersion expectedVersion) throws Exception {
    observed.set(null);
    HttpClient client = vertx.createHttpClient(options);
    try {
      HttpVersion version = client.request(new RequestOptions().setMethod(HttpMethod.GET).setHost("127.0.0.1")
              .setPort(server.actualPort()).setURI("/log"))
          .compose(req -> req.send())
          .compose(res -> res.body().map(body -> {
            assertEquals(200, res.statusCode());
            return res.version();
          }))
          .toCompletionStage().toCompletableFuture().get(10, SECONDS);
      assertEquals(expectedVersion, version);
    }
    finally {
      client.close().toCompletionStage().toCompletableFuture().get(10, SECONDS);
    }
    Observed result = observed.get();
    assertNotNull(result);
    return result;
  }

  @Test
  void http1Request() throws Exception {
    Observed result = request(new HttpClientOptions(), HttpVersion.HTTP_1_1);

    assertEquals(Boolean.TRUE, result.onEventLoopInHandler());
    assertEquals(Boolean.FALSE, result.onEventLoopInBlockingCode());
    assertTrue(result.logEntry().startsWith("HTTP Response:"), result.logEntry());
  }

  @Test
  void http2ClearTextRequest() throws Exception {
    Observed result = request(new HttpClientOptions().setProtocolVersion(HttpVersion.HTTP_2).setHttp2ClearTextUpgrade(false),
        HttpVersion.HTTP_2);

    assertEquals(Boolean.TRUE, result.onEventLoopInHandler());
    assertEquals(Boolean.FALSE, result.onEventLoopInBlockingCode());
    assertTrue(result.logEntry().startsWith("HTTP/2 Response:"), result.logEntry());
  }
}

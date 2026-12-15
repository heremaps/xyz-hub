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

package com.here.xyz.hub.task;

import static io.netty.handler.codec.http.HttpResponseStatus.BAD_REQUEST;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.util.service.HttpException;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.RequestOptions;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.BodyHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Pins that FeatureTaskHandler#getObjectsAsList releases the request body and the parsed parameters of the routing context, as
 * observed with Vert.x 4.5.
 */
class FeatureTaskHandlerBodyReleaseTest {

  private static final AtomicReference<Observed> observed = new AtomicReference<>();

  private static Vertx vertx;
  private static HttpServer server;
  private static HttpClient client;

  private record Observed(List<Map<String, Object>> objects, Throwable failure, Buffer buffer, String string, Object jsonObject,
      int length, boolean available, boolean requestParametersPresent, boolean parsedParametersPresent) {}

  @BeforeAll
  static void setUpAll() throws Exception {
    vertx = Vertx.vertx();
    Method getObjectsAsList = FeatureTaskHandler.class.getDeclaredMethod("getObjectsAsList", RoutingContext.class);
    getObjectsAsList.setAccessible(true);

    Router router = Router.router(vertx);
    router.route().handler(BodyHandler.create()).handler(ctx -> {
      ctx.data().put("requestParameters", "requestParameters");
      ctx.data().put("parsedParameters", "parsedParameters");
      List<Map<String, Object>> objects = null;
      Throwable failure = null;
      try {
        //noinspection unchecked
        objects = (List<Map<String, Object>>) getObjectsAsList.invoke(null, ctx);
      }
      catch (InvocationTargetException e) {
        failure = e.getCause();
      }
      catch (Exception e) {
        failure = e;
      }
      observed.set(new Observed(objects, failure, ctx.body().buffer(), ctx.body().asString(), ctx.body().asJsonObject(),
          ctx.body().length(), ctx.body().available(), ctx.data().containsKey("requestParameters"),
          ctx.data().containsKey("parsedParameters")));
      ctx.response().end();
    });

    server = vertx.createHttpServer().requestHandler(router).listen(0, "127.0.0.1").toCompletionStage().toCompletableFuture()
        .get(10, SECONDS);
    client = vertx.createHttpClient();
  }

  @AfterAll
  static void tearDownAll() throws Exception {
    vertx.close().toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }

  private static Observed post(String body) throws Exception {
    observed.set(null);
    int status = client.request(new RequestOptions().setMethod(HttpMethod.POST).setHost("127.0.0.1").setPort(server.actualPort())
            .setURI("/features").putHeader("Content-Type", "application/geo+json"))
        .compose(req -> req.send(body))
        .compose(res -> res.body().map(b -> res.statusCode()))
        .toCompletionStage().toCompletableFuture().get(10, SECONDS);
    assertEquals(200, status);
    Observed result = observed.get();
    assertNotNull(result);
    return result;
  }

  private static void assertReleased(Observed result) {
    assertNull(result.buffer(), "body buffer");
    assertNull(result.string(), "body as string");
    assertNull(result.jsonObject(), "body as JSON object");
    assertEquals(-1, result.length(), "body length");
    //available() only tells whether a BodyHandler ran
    assertTrue(result.available(), "body available");
    assertFalse(result.requestParametersPresent(), "requestParameters in the context data");
    assertFalse(result.parsedParametersPresent(), "parsedParameters in the context data");
  }

  @Test
  void featureCollectionBody() throws Exception {
    Observed result = post("{\"type\":\"FeatureCollection\",\"features\":[{\"type\":\"Feature\",\"id\":\"a\"},"
        + "{\"type\":\"Feature\",\"id\":\"b\"}]}");

    assertNull(result.failure());
    assertEquals(2, result.objects().size());
    assertEquals("a", result.objects().get(0).get("id"));
    assertEquals("b", result.objects().get(1).get("id"));
    assertReleased(result);
  }

  @Test
  void featureBody() throws Exception {
    Observed result = post("{\"type\":\"Feature\",\"id\":\"a\"}");

    assertNull(result.failure());
    assertEquals(1, result.objects().size());
    assertEquals("a", result.objects().get(0).get("id"));
    assertReleased(result);
  }

  @Test
  void invalidJsonBody() throws Exception {
    Observed result = post("{\"type\":\"Feature\",");

    assertNull(result.objects());
    HttpException e = assertInstanceOf(HttpException.class, result.failure());
    assertEquals(BAD_REQUEST, e.status);
    assertTrue(e.getMessage().startsWith("Invalid JSON input string: "), e.getMessage());
    assertReleased(result);
  }
}

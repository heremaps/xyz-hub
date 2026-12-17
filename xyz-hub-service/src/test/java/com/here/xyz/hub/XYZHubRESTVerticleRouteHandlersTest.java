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

package com.here.xyz.hub;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import com.google.common.io.ByteStreams;
import com.here.xyz.hub.auth.AuthorizationType;
import com.here.xyz.hub.auth.ExtendedJWTAuthHandler;
import com.here.xyz.hub.auth.JwtGenerator;
import com.here.xyz.hub.auth.XyzAuthProvider;
import com.here.xyz.models.hub.jwt.JWTPayload;
import com.here.xyz.util.openapi.OpenApiGenerator;
import com.here.xyz.util.service.Core;
import io.vertx.core.Handler;
import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.RequestOptions;
import io.vertx.ext.auth.PubSecKeyOptions;
import io.vertx.ext.auth.jwt.JWTAuthOptions;
import io.vertx.ext.web.Route;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.AuthenticationHandler;
import io.vertx.ext.web.handler.BodyHandler;
import io.vertx.ext.web.handler.HttpException;
import io.vertx.ext.web.openapi.router.RouterBuilder;
import io.vertx.openapi.contract.OpenAPIContract;
import java.io.File;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Pins the handler chain of the Hub's contract routes as on Vert.x 4.5: body handler, JWT handler, API handler, and no handler added by
 * the router builder for the contract's security requirements.
 */
class XYZHubRESTVerticleRouteHandlersTest {

  private static final AtomicReference<Throwable> failure = new AtomicReference<>();
  private static final AtomicReference<String> apiCalledBy = new AtomicReference<>();
  private static Config previousConfiguration;
  private static Vertx previousVertx;
  private static Vertx vertx;
  private static Router router;
  private static AuthenticationHandler jwtHandler;
  private static Handler<RoutingContext> apiHandler;
  private static HttpServer server;
  private static HttpClient client;

  @TempDir
  static File tempDir;

  @BeforeAll
  static void setUpAll() throws Exception {
    previousConfiguration = Service.configuration;
    previousVertx = Core.vertx;
    Core.vertx = vertx = Vertx.vertx();
    Config config = new Config();
    config.JWT_PUB_KEY = new String(ByteStreams.toByteArray(
        XYZHubRESTVerticleRouteHandlersTest.class.getResourceAsStream("/auth/jwt.pub")), StandardCharsets.UTF_8).trim();
    config.XYZ_HUB_AUTH = AuthorizationType.JWT;
    Service.configuration = config;

    //Generated like in the static block of XYZHubRESTVerticle
    byte[] openapi = ByteStreams.toByteArray(Objects.requireNonNull(
        XYZHubRESTVerticleRouteHandlersTest.class.getResourceAsStream("/openapi.yaml")));
    byte[] recipes = ByteStreams.toByteArray(Objects.requireNonNull(
        XYZHubRESTVerticleRouteHandlersTest.class.getResourceAsStream("/openapi-recipes.yaml")));
    File contractFile = new File(tempDir, "contract.yaml");
    Files.write(contractFile.toPath(), OpenApiGenerator.generate(openapi, recipes, "contract"));
    OpenAPIContract contract = XYZHubRESTVerticle.createContract(vertx, contractFile.getPath()).toCompletionStage()
        .toCompletableFuture().get(30, SECONDS);

    RouterBuilder rb = RouterBuilder.create(vertx, contract);
    //Same as XYZHubRESTVerticle#createJWTHandler
    jwtHandler = new ExtendedJWTAuthHandler(new XyzAuthProvider(vertx, new JWTAuthOptions().addPubSecKey(
        new PubSecKeyOptions().setAlgorithm("RS256").setBuffer(Service.configuration.getJwtPubKey()))), null);
    XYZHubRESTVerticle.addRouteHandlers(rb, jwtHandler);
    apiHandler = ctx -> {
      apiCalledBy.set(ctx.user().principal().getString("aid"));
      ctx.response().end();
    };
    //The Hub APIs switch off the request validation on all routes
    rb.getRoutes().forEach(route -> route.setDoValidation(false));
    rb.getRoute("getSpaces").addHandler(apiHandler);
    router = rb.createRouter();
    router.route().failureHandler(ctx -> {
      failure.set(ctx.failure());
      ctx.response().setStatusCode(ctx.statusCode()).end();
    });

    server = vertx.createHttpServer().requestHandler(router).listen(0, "127.0.0.1").toCompletionStage().toCompletableFuture()
        .get(10, SECONDS);
    client = vertx.createHttpClient();
  }

  @AfterAll
  static void tearDownAll() throws Exception {
    client.close().toCompletionStage().toCompletableFuture().get(10, SECONDS);
    server.close().toCompletionStage().toCompletableFuture().get(10, SECONDS);
    Core.vertx = previousVertx;
    Service.configuration = previousConfiguration;
    vertx.close().toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }

  @BeforeEach
  void reset() {
    failure.set(null);
    apiCalledBy.set(null);
  }

  @Test
  void routeHandlersAreBodyJwtApi() throws Exception {
    Route route = router.getRoutes().stream()
        .filter(r -> "/hub/spaces".equals(r.getPath()) && r.methods() != null && r.methods().contains(HttpMethod.GET))
        .findFirst().orElseThrow();
    List<Handler<RoutingContext>> handlers = contextHandlers(route);
    assertEquals(3, handlers.size(), () -> "Handlers: " + handlers);
    assertInstanceOf(BodyHandler.class, handlers.get(0));
    assertSame(jwtHandler, handlers.get(1));
    assertSame(apiHandler, handlers.get(2));
  }

  @Test
  void validTokenReachesTheApiHandler() throws Exception {
    assertEquals(200, request("Bearer " + validToken()));
    assertEquals("XYZHubRESTVerticleRouteHandlersTest", apiCalledBy.get());
    assertNull(failure.get());
  }

  @Test
  void invalidTokenFailsInTheJwtHandler() throws Exception {
    String token = validToken();
    //Break the signature
    String invalid = token.substring(0, token.length() - 4) + (token.endsWith("AAAA") ? "BBBB" : "AAAA");
    assertEquals(401, request("Bearer " + invalid));
    assertNull(apiCalledBy.get());
    assertEquals(401, assertInstanceOf(HttpException.class, failure.get()).getStatusCode());
  }

  private static int request(String authorization) throws Exception {
    RequestOptions options = new RequestOptions().setMethod(HttpMethod.GET).setHost("127.0.0.1").setPort(server.actualPort())
        .setURI("/hub/spaces").setHeaders(MultiMap.caseInsensitiveMultiMap().add("Authorization", authorization));
    return client.request(options)
        .compose(req -> req.send())
        .compose(res -> res.body().map(body -> res.statusCode()))
        .toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }

  private static String validToken() {
    JWTPayload payload = new JWTPayload();
    payload.aid = "XYZHubRESTVerticleRouteHandlersTest";
    payload.cid = "test-app";
    payload.exp = 2000000000;
    return JwtGenerator.generateToken(payload);
  }

  @SuppressWarnings("unchecked")
  static List<Handler<RoutingContext>> contextHandlers(Route route) throws Exception {
    //Vert.x keeps the handlers of a route in its internal RouteState
    Method stateMethod = route.getClass().getDeclaredMethod("state");
    stateMethod.setAccessible(true);
    Object state = stateMethod.invoke(route);
    Method handlersMethod = state.getClass().getDeclaredMethod("getContextHandlers");
    handlersMethod.setAccessible(true);
    return (List<Handler<RoutingContext>>) handlersMethod.invoke(state);
  }
}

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

package com.here.xyz.jobs.service;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpMethod;
import io.vertx.ext.web.Route;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.AuthenticationHandler;
import io.vertx.ext.web.handler.BodyHandler;
import java.lang.reflect.Method;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Pins the handler chain of the job contract routes as on Vert.x 4.5: body handler, API handler, and no handler added by the router
 * builder for the contract's security requirements.
 */
class JobRouterRouteHandlersTest {

  private static Config previousConfig;
  private static Vertx vertx;

  @BeforeAll
  static void setUpAll() {
    previousConfig = Config.instance;
    Config config = new Config();
    config.HUB_ENDPOINT = "http://localhost:8080/hub";
    vertx = Vertx.vertx();
  }

  @AfterAll
  static void tearDownAll() throws Exception {
    vertx.close().toCompletionStage().toCompletableFuture().get(10, SECONDS);
    Config.instance = previousConfig;
  }

  @Test
  void routeHandlersAreBodyApi() throws Exception {
    Router router = new JobRouter().buildRoutes(vertx).toCompletionStage().toCompletableFuture().get(30, SECONDS);
    Route route = router.getRoutes().stream()
        .filter(r -> "/jobs".equals(r.getPath()) && r.methods() != null && r.methods().contains(HttpMethod.GET))
        .findFirst().orElseThrow();
    List<Handler<RoutingContext>> handlers = contextHandlers(route);
    assertEquals(2, handlers.size(), () -> "Handlers: " + handlers);
    assertInstanceOf(BodyHandler.class, handlers.get(0));
    assertFalse(handlers.get(1) instanceof AuthenticationHandler, () -> "Handlers: " + handlers);
  }

  @SuppressWarnings("unchecked")
  private static List<Handler<RoutingContext>> contextHandlers(Route route) throws Exception {
    //Vert.x keeps the handlers of a route in its internal RouteState
    Method stateMethod = route.getClass().getDeclaredMethod("state");
    stateMethod.setAccessible(true);
    Object state = stateMethod.invoke(route);
    Method handlersMethod = state.getClass().getDeclaredMethod("getContextHandlers");
    handlersMethod.setAccessible(true);
    return (List<Handler<RoutingContext>>) handlersMethod.invoke(state);
  }
}

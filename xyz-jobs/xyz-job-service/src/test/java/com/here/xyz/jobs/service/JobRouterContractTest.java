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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.openapi.contract.OpenAPIContract;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Pins the job service's contract handling as observed with Vert.x 4.5: the full router builds from the job contract and the contract
 * accepts the media types of the Vert.x default list only (the job service does not see the Hub's MediaType shadow).
 */
class JobRouterContractTest {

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
  void buildRoutesSucceeds() throws Exception {
    Router router = new JobRouter().buildRoutes(vertx).toCompletionStage().toCompletableFuture().get(30, SECONDS);
    assertNotNull(router);
    assertTrue(router.getRoutes().size() > 1, "routes of the job router");
  }

  @ParameterizedTest
  @ValueSource(strings = {"application/json", "application/json; charset=utf-8", "multipart/form-data", "application/hal+json"})
  void supportedMediaTypeLoads(String mediaType) throws Exception {
    //Request body media types are stored without white spaces, response media types as declared
    assertEquals(Set.of(mediaType.replace(" ", "")),
        load(requestContract(mediaType)).operation("op").getRequestBody().getContent().keySet());
    assertEquals(Set.of(mediaType), load(responseContract(mediaType)).operation("op").getResponse(200).getContent().keySet());
  }

  @ParameterizedTest
  @ValueSource(strings = {"application/geo+json", "text/plain", "application/vnd.foo+json"})
  void unsupportedMediaTypeFails(String mediaType) {
    assertUnsupported(requestContract(mediaType));
    assertUnsupported(responseContract(mediaType));
  }

  private static void assertUnsupported(JsonObject contract) {
    ExecutionException e = assertThrows(ExecutionException.class, () -> load(contract));
    assertTrue(e.getCause().getMessage().contains("unsupported media type"), () -> "Unexpected failure: " + e.getCause());
  }

  private static OpenAPIContract load(JsonObject contract) throws Exception {
    return JobRouter.createContract(vertx, contract).toCompletionStage().toCompletableFuture().get(30, SECONDS);
  }

  private static JsonObject requestContract(String mediaType) {
    return contract(new JsonObject()
        .put("operationId", "op")
        .put("requestBody", new JsonObject().put("content", content(mediaType)))
        .put("responses", new JsonObject().put("200", new JsonObject().put("description", "OK"))));
  }

  private static JsonObject responseContract(String mediaType) {
    return contract(new JsonObject()
        .put("operationId", "op")
        .put("responses", new JsonObject().put("200", new JsonObject().put("description", "OK").put("content", content(mediaType)))));
  }

  private static JsonObject content(String mediaType) {
    return new JsonObject().put(mediaType, new JsonObject().put("schema", new JsonObject().put("type", "object")));
  }

  private static JsonObject contract(JsonObject operation) {
    return new JsonObject()
        .put("openapi", "3.0.2")
        .put("info", new JsonObject().put("title", "Media type test").put("version", "1.0.0"))
        .put("paths", new JsonObject().put("/test", new JsonObject().put("post", operation)));
  }
}

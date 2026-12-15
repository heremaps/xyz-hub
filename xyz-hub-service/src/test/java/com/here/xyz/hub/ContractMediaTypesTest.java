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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.io.ByteStreams;
import com.here.xyz.util.openapi.OpenApiGenerator;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.openapi.contract.OpenAPIContract;
import io.vertx.openapi.contract.Operation;
import io.vertx.openapi.contract.Response;
import java.io.File;
import java.nio.file.Files;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Pins which media types the Hub's OpenAPI contract may declare, as loaded by {@link XYZHubRESTVerticle#createContract} with
 * Vert.x 4.5 (where the Hub shadows io.vertx.openapi.contract.MediaType).
 */
class ContractMediaTypesTest {

  private static Vertx vertx;

  @TempDir
  static File tempDir;

  @BeforeAll
  static void setUpAll() {
    vertx = Vertx.vertx();
  }

  @AfterAll
  static void tearDownAll() throws Exception {
    vertx.close().toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }

  @Test
  void hubContractLoads() throws Exception {
    //Generated like in the static block of XYZHubRESTVerticle
    byte[] openapi = ByteStreams.toByteArray(Objects.requireNonNull(ContractMediaTypesTest.class.getResourceAsStream("/openapi.yaml")));
    byte[] recipes = ByteStreams.toByteArray(Objects.requireNonNull(
        ContractMediaTypesTest.class.getResourceAsStream("/openapi-recipes.yaml")));
    File contractFile = new File(tempDir, "contract.yaml");
    Files.write(contractFile.toPath(), OpenApiGenerator.generate(openapi, recipes, "contract"));

    OpenAPIContract contract = load(contractFile);

    Set<String> requestTypes = new TreeSet<>();
    Set<String> responseTypes = new TreeSet<>();
    for (Operation operation : contract.operations()) {
      if (operation.getRequestBody() != null)
        requestTypes.addAll(operation.getRequestBody().getContent().keySet());
      if (operation.getDefaultResponse() != null)
        responseTypes.addAll(operation.getDefaultResponse().getContent().keySet());
      for (int code = 100; code < 600; code++) {
        Response response = operation.getResponse(code);
        if (response != null)
          responseTypes.addAll(response.getContent().keySet());
      }
    }

    assertTrue(contract.operations().size() > 0);
    assertTrue(requestTypes.contains("application/geo+json"), () -> "Request media types: " + requestTypes);
    assertTrue(requestTypes.contains("application/vnd.here.feature-modification-list"), () -> "Request media types: " + requestTypes);
    assertTrue(responseTypes.contains("application/geo+json"), () -> "Response media types: " + responseTypes);
    assertEquals(Set.of("application/geo+json", "application/json", "application/vnd.here.feature-modification-list"),
        requestTypes);
    assertEquals(Set.of("application/geo+json", "application/json", "application/vnd.here.changeset",
        "application/vnd.here.changeset-collection", "application/vnd.mapbox-vector-tile", "application/x-empty"), responseTypes);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "application/json",
      "application/json; charset=utf-8",
      "multipart/form-data",
      "application/hal+json",
      "application/vnd.here.changeset-collection",
      "application/vnd.here.changeset",
      "application/vnd.here.compact-changeset",
      "application/geo+json",
      "application/vnd.mapbox-vector-tile",
      "application/vnd.here.feature-modification-list",
      "application/vnd.here.map-changeset",
      "application/x-empty",
      "text/plain",
      //Matched case-insensitively
      "APPLICATION/GEO+JSON"
  })
  void supportedMediaTypeLoads(String mediaType) throws Exception {
    //Request body media types are stored without white spaces, response media types as declared
    assertEquals(Set.of(mediaType.replace(" ", "")),
        load(requestContract(mediaType)).operation("op").getRequestBody().getContent().keySet());
    assertEquals(Set.of(mediaType), load(responseContract(mediaType)).operation("op").getResponse(200).getContent().keySet());
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "application/geo+json-seq",
      "application/octet-stream",
      "application/x-www-form-urlencoded",
      "application/vnd.foo+json",
      "text/plain; charset=utf-8"
  })
  void unsupportedMediaTypeFails(String mediaType) {
    assertUnsupported(requestContract(mediaType));
    assertUnsupported(responseContract(mediaType));
  }

  private static void assertUnsupported(File contract) {
    ExecutionException e = assertThrows(ExecutionException.class, () -> load(contract));
    assertTrue(e.getCause().getMessage().contains("unsupported media type"), () -> "Unexpected failure: " + e.getCause());
  }

  private static OpenAPIContract load(File contract) throws Exception {
    return XYZHubRESTVerticle.createContract(vertx, contract.getAbsolutePath()).toCompletionStage().toCompletableFuture()
        .get(30, SECONDS);
  }

  private static File requestContract(String mediaType) {
    return write(new JsonObject()
        .put("operationId", "op")
        .put("requestBody", new JsonObject().put("content", content(mediaType)))
        .put("responses", new JsonObject().put("200", new JsonObject().put("description", "OK"))));
  }

  private static File responseContract(String mediaType) {
    return write(new JsonObject()
        .put("operationId", "op")
        .put("responses", new JsonObject().put("200", new JsonObject().put("description", "OK").put("content", content(mediaType)))));
  }

  private static JsonObject content(String mediaType) {
    return new JsonObject().put(mediaType, new JsonObject().put("schema", new JsonObject().put("type", "object")));
  }

  private static File write(JsonObject operation) {
    JsonObject contract = new JsonObject()
        .put("openapi", "3.0.2")
        .put("info", new JsonObject().put("title", "Media type test").put("version", "1.0.0"))
        .put("paths", new JsonObject().put("/test", new JsonObject().put("post", operation)));
    try {
      File file = File.createTempFile("media-type-", ".json", tempDir);
      Files.writeString(file.toPath(), contract.encodePrettily());
      return file;
    }
    catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }
}

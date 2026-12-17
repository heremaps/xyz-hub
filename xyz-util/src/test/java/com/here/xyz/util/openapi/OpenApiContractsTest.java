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

package com.here.xyz.util.openapi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Test;

public class OpenApiContractsTest {

  private static JsonObject contract() {
    JsonArray security = new JsonArray().add(new JsonObject().put("AccessToken", new JsonArray()));
    return new JsonObject()
        .put("openapi", "3.0.2")
        .put("security", security.copy())
        .put("paths", new JsonObject()
            .put("/a", new JsonObject()
                .put("parameters", new JsonArray())
                .put("get", new JsonObject().put("operationId", "getA").put("security", security.copy()))
                .put("post", new JsonObject().put("operationId", "postA")))
            .put("/b", new JsonObject().put("$ref", "#/components/pathItems/b")))
        .put("components", new JsonObject().put("securitySchemes", new JsonObject().put("AccessToken", new JsonObject())));
  }

  @Test
  void removesGlobalAndOperationSecurity() {
    JsonObject result = OpenApiContracts.withoutSecurityRequirements(contract());
    assertFalse(result.containsKey("security"));
    assertFalse(result.getJsonObject("paths").getJsonObject("/a").getJsonObject("get").containsKey("security"));
    assertEquals("getA", result.getJsonObject("paths").getJsonObject("/a").getJsonObject("get").getString("operationId"));
    assertEquals("postA", result.getJsonObject("paths").getJsonObject("/a").getJsonObject("post").getString("operationId"));
    assertEquals("#/components/pathItems/b", result.getJsonObject("paths").getJsonObject("/b").getString("$ref"));
    assertTrue(result.getJsonObject("components").getJsonObject("securitySchemes").containsKey("AccessToken"));
  }

  @Test
  void keepsTheInput() {
    JsonObject input = contract();
    OpenApiContracts.withoutSecurityRequirements(input);
    assertEquals(contract(), input);
  }
}

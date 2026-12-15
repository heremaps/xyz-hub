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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * Prepares OpenAPI contracts for the Vert.x OpenAPI router.
 */
public class OpenApiContracts {

  private static final List<String> OPERATION_KEYS = List.of("get", "put", "post", "delete", "options", "head", "patch", "trace");

  private OpenApiContracts() {}

  /**
   * Returns a copy of the contract without the global and the operation-level "security" requirements.
   * <p>
   * Use it for the contract a router is built from, when the service authenticates with its own handlers. Vert.x 5's router builder
   * puts an authentication handler first on every route with security requirements (an anonymous one if no handler is registered),
   * and a body handler added afterwards is rejected ("Cannot add [BODY] handler to route with [AUTHENTICATION] handler").
   * Without requirements the routes get only the added handlers, in the order added, as with Vert.x 4.5.
   * The contract that is published to clients stays unchanged.
   *
   * @param contract The contract
   * @return A copy of the contract without security requirements
   */
  public static JsonObject withoutSecurityRequirements(JsonObject contract) {
    JsonObject copy = contract.copy();
    copy.remove("security");
    JsonObject paths = copy.getJsonObject("paths");
    if (paths != null)
      for (String path : paths.fieldNames()) {
        if (!(paths.getValue(path) instanceof JsonObject pathItem))
          continue;
        for (String key : OPERATION_KEYS)
          if (pathItem.getValue(key) instanceof JsonObject operation)
            operation.remove("security");
      }
    return copy;
  }

  /**
   * Reads a YAML or JSON contract file and removes its security requirements, see {@link #withoutSecurityRequirements(JsonObject)}.
   *
   * @param vertx The Vert.x instance
   * @param contractPath The path of the contract file
   * @return The contract without security requirements
   */
  public static Future<JsonObject> readWithoutSecurityRequirements(Vertx vertx, String contractPath) {
    return vertx.fileSystem().readFile(contractPath).compose(content -> {
      try {
        return Future.succeededFuture(withoutSecurityRequirements(
            new JsonObject(new ObjectMapper(new YAMLFactory()).readValue(content.getBytes(), Map.class))));
      }
      catch (IOException e) {
        return Future.failedFuture(e);
      }
    });
  }
}

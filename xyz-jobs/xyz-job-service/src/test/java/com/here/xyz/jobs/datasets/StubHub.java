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

package com.here.xyz.jobs.datasets;

import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static java.util.concurrent.TimeUnit.SECONDS;

import com.here.xyz.XyzSerializable;
import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.models.hub.Space;
import com.here.xyz.models.hub.Tag;
import com.here.xyz.responses.StatisticsResponse;
import com.here.xyz.responses.StatisticsResponse.Value;
import com.here.xyz.util.service.Core;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerRequest;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A minimal Hub that answers the requests the job service sends to resolve version refs: the space, its statistics (with the HEAD
 * version per context) and its tags. It records the requests it receives.
 */
public class StubHub implements AutoCloseable {
  private final HttpServer server;
  private final Map<String, Long> heads = new ConcurrentHashMap<>();
  private final Map<String, Long> tags = new ConcurrentHashMap<>();
  private final List<String> requests = new CopyOnWriteArrayList<>();

  public StubHub() throws Exception {
    server = Core.vertx.createHttpServer()
        .requestHandler(this::handle)
        .listen(0)
        .toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }

  public String endpoint() {
    return "http://localhost:" + server.actualPort() + "/hub";
  }

  public void setHead(String spaceId, long version) {
    setHead(spaceId, DEFAULT, version);
  }

  public void setHead(String spaceId, SpaceContext context, long version) {
    heads.put(spaceId + ":" + context, version);
  }

  public void setTag(String spaceId, String tag, long version) {
    tags.put(spaceId + ":" + tag, version);
  }

  /**
   * @return The received requests, each as path and query
   */
  public List<String> requests() {
    return List.copyOf(requests);
  }

  /**
   * @param part A part of the path, e.g. "/statistics"
   * @return The received requests whose path or query contains the specified part
   */
  public List<String> requests(String part) {
    return requests.stream().filter(request -> request.contains(part)).toList();
  }

  @Override
  public void close() throws Exception {
    server.close().toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }

  private void handle(HttpServerRequest request) {
    requests.add(request.path() + (request.query() != null ? "?" + request.query() : ""));
    String prefix = "/hub/spaces/";
    if (!request.path().startsWith(prefix)) {
      respond(request, 404, "{}");
      return;
    }
    String[] parts = request.path().substring(prefix.length()).split("/");
    String spaceId = parts[0];
    if (parts.length == 1)
      respond(request, 200, XyzSerializable.serialize(new Space().withId(spaceId)));
    else if (parts.length == 2 && "statistics".equals(parts[1])) {
      String context = request.getParam("context") != null ? request.getParam("context") : DEFAULT.name();
      Long head = heads.get(spaceId + ":" + context);
      if (head == null)
        respond(request, 404, "{}");
      else
        respond(request, 200, new StatisticsResponse().withMinVersion(new Value<>(0L)).withMaxVersion(new Value<>(head)).serialize());
    }
    else if (parts.length == 3 && "tags".equals(parts[1])) {
      Long version = tags.get(spaceId + ":" + parts[2]);
      if (version == null)
        respond(request, 404, "{}");
      else
        respond(request, 200, new Tag().withId(parts[2]).withVersion(version).serialize());
    }
    else
      respond(request, 404, "{}");
  }

  private static void respond(HttpServerRequest request, int statusCode, String body) {
    request.response().setStatusCode(statusCode).putHeader("content-type", "application/json").end(body);
  }
}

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

package com.here.xyz.hub.util;

import io.vertx.core.Vertx;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.PoolOptions;
import io.vertx.core.net.AddressResolver;
import io.vertx.core.net.SocketAddress;
import io.vertx.ext.web.client.WebClient;
import io.vertx.ext.web.client.WebClientOptions;
import java.util.List;

/**
 * Creates HTTP clients that resolve the host name for every new connection, as Vert.x 4.5 did.
 * <p>
 * The mapping address resolver passes the unresolved host:port to the connection pool, so each new connection is resolved by the
 * Vert.x DNS resolver (its cache honours the record TTL, the first address is taken) and there is one pool per host:port, which
 * keeps the connection cap of the {@link PoolOptions}. Without it, Vert.x 5.1+ resolves a host once per endpoint (first address)
 * and keeps that address for up to 5 minutes, so new connections don't follow DNS changes.
 */
public class HttpClients {

  private HttpClients() {}

  public static HttpClient create(Vertx vertx, HttpClientOptions options, PoolOptions poolOptions) {
    return vertx.httpClientBuilder()
        .with(options)
        .with(poolOptions)
        .withAddressResolver(AddressResolver.mappingResolver((SocketAddress address) -> List.of(address)))
        .build();
  }

  public static WebClient createWebClient(Vertx vertx, WebClientOptions options) {
    return WebClient.wrap(create(vertx, options, new PoolOptions()), options);
  }
}

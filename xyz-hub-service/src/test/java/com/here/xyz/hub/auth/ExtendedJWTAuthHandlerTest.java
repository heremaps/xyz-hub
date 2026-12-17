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

package com.here.xyz.hub.auth;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import com.google.common.io.ByteStreams;
import com.here.xyz.hub.Config;
import com.here.xyz.hub.Service;
import com.here.xyz.models.hub.jwt.JWTPayload;
import com.here.xyz.util.service.Core;
import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.RequestOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.auth.PubSecKeyOptions;
import io.vertx.ext.auth.User;
import io.vertx.ext.auth.jwt.JWTAuthOptions;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.AuthenticationHandler;
import io.vertx.ext.web.handler.BodyHandler;
import io.vertx.ext.web.handler.HttpException;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.Deflater;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Pins the authentication behavior of {@link ExtendedJWTAuthHandler} and the user cache of {@link XyzAuthProvider} as observed with
 * Vert.x 4.5: status, failure and cause chain, the WWW-Authenticate header and the principal for every way a token can be passed.
 */
class ExtendedJWTAuthHandlerTest {

  private static final String WWW_AUTHENTICATE = "WWW-Authenticate";
  private static final AtomicReference<Observed> observed = new AtomicReference<>();

  private static Config previousConfiguration;
  private static Vertx previousVertx;
  private static Vertx vertx;
  private static HttpServer server;
  private static HttpClient client;

  private record Observed(int status, User user, String accessToken, Throwable failure, String wwwAuthenticate) {}

  @BeforeAll
  static void setUpAll() throws Exception {
    previousConfiguration = Service.configuration;
    previousVertx = Core.vertx;
    Core.vertx = vertx = Vertx.vertx();

    Config config = new Config();
    config.JWT_PUB_KEY = new String(ByteStreams.toByteArray(ExtendedJWTAuthHandlerTest.class.getResourceAsStream("/auth/jwt.pub")),
        StandardCharsets.UTF_8).trim();
    Service.configuration = config;

    //ALLOW_ANONYMOUS_ACCESS is read when the handler is created
    config.XYZ_HUB_AUTH = AuthorizationType.DUMMY;
    AuthenticationHandler dummyHandler = createJWTHandler();
    config.XYZ_HUB_AUTH = AuthorizationType.JWT;
    AuthenticationHandler jwtHandler = createJWTHandler();

    Router router = Router.router(vertx);
    addRoute(router, "/dummy", dummyHandler);
    addRoute(router, "/jwt", jwtHandler);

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

  //Same as XYZHubRESTVerticle#createJWTHandler
  private static AuthenticationHandler createJWTHandler() {
    JWTAuthOptions authConfig = new JWTAuthOptions().addPubSecKey(
        new PubSecKeyOptions().setAlgorithm("RS256")
            .setBuffer(Service.configuration.getJwtPubKey()));

    return new ExtendedJWTAuthHandler(new XyzAuthProvider(vertx, authConfig), null);
  }

  private static void addRoute(Router router, String path, AuthenticationHandler authHandler) {
    router.route(path)
        .handler(BodyHandler.create())
        .handler(authHandler)
        .handler(ctx -> {
          observed.set(new Observed(200, ctx.user(), ctx.get("access_token"), null, ctx.response().headers().get(WWW_AUTHENTICATE)));
          ctx.response().end();
        })
        .failureHandler(ctx -> {
          observed.set(new Observed(ctx.statusCode(), ctx.user(), ctx.get("access_token"), ctx.failure(),
              ctx.response().headers().get(WWW_AUTHENTICATE)));
          ctx.response().setStatusCode(ctx.statusCode()).end();
        });
  }

  private static Observed request(String path, String authorization) throws Exception {
    observed.set(null);
    RequestOptions options = new RequestOptions().setMethod(HttpMethod.GET).setHost("127.0.0.1").setPort(server.actualPort())
        .setURI(path);
    if (authorization != null)
      options.setHeaders(MultiMap.caseInsensitiveMultiMap().add("Authorization", authorization));
    int status = client.request(options)
        .compose(req -> req.send())
        .compose(res -> res.body().map(body -> res.statusCode()))
        .toCompletionStage().toCompletableFuture().get(10, SECONDS);
    Observed result = observed.get();
    assertNotNull(result, "Nothing observed for " + path);
    assertEquals(result.status(), status, "HTTP status of the response");
    return result;
  }

  private static String token(int exp) {
    JWTPayload payload = new JWTPayload();
    payload.aid = "ExtendedJWTAuthHandlerTest";
    payload.cid = "test-app";
    payload.exp = exp;
    return JwtGenerator.generateToken(payload);
  }

  private static String validToken() {
    return token(2000000000);
  }

  private static String compress(String jwt) {
    Deflater deflater = new Deflater();
    deflater.setInput(jwt.getBytes(StandardCharsets.UTF_8));
    deflater.finish();
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    byte[] buf = new byte[1024];
    while (!deflater.finished())
      bos.write(buf, 0, deflater.deflate(buf));
    deflater.end();
    return Base64.getEncoder().encodeToString(bos.toByteArray());
  }

  /**
   * @return One line per element of the failure's cause chain. The failure and its cause are described by class name, HTTP status and
   * payload (for HttpExceptions) and message, deeper causes (thrown by the JWT provider) by their message only.
   */
  private static List<String> chain(Throwable t) {
    List<String> chain = new ArrayList<>();
    for (int depth = 0; t != null; t = t.getCause(), depth++) {
      if (depth >= 2)
        chain.add(t.getMessage());
      else if (t instanceof HttpException e)
        chain.add(t.getClass().getName() + "(" + e.getStatusCode() + (e.getPayload() != null ? ", " + e.getPayload() : "") + "): "
            + t.getMessage());
      else
        chain.add(t.getClass().getName() + ": " + t.getMessage());
    }
    return chain;
  }

  private static void assertUnauthorized(Observed result, String... expectedChain) {
    assertEquals(401, result.status());
    assertNull(result.user());
    assertNull(result.wwwAuthenticate(), "WWW-Authenticate header");
    assertEquals(List.of(expectedChain), chain(result.failure()));
  }

  @Test
  void validBearerToken() throws Exception {
    String jwt = validToken();
    Observed result = request("/jwt", "Bearer " + jwt);

    assertEquals(200, result.status());
    assertNull(result.accessToken());
    assertNull(result.wwwAuthenticate());
    JsonObject principal = result.user().principal();
    assertEquals(Set.of("access_token", "aid", "cid", "jwt"), principal.fieldNames(), principal::encode);
    assertEquals(jwt, principal.getString("access_token"));
    assertEquals("ExtendedJWTAuthHandlerTest", principal.getString("aid"));
    assertEquals("test-app", principal.getString("cid"));
    assertEquals(jwt, principal.getString("jwt"));
    //The provider keeps exp and iat in the attributes, not in the principal
    JsonObject attributes = result.user().attributes();
    assertEquals(2000000000, attributes.getInteger("exp"), attributes::encode);
    assertNotNull(attributes.getLong("iat"), attributes::encode);
  }

  @Test
  void accessTokenQueryParameter() throws Exception {
    String jwt = validToken();
    Observed result = request("/jwt?access_token=" + jwt, null);

    assertEquals(200, result.status());
    assertEquals(jwt, result.accessToken());
    assertEquals(jwt, result.user().principal().getString("jwt"));
    assertEquals("ExtendedJWTAuthHandlerTest", result.user().principal().getString("aid"));
  }

  @Test
  void compressedToken() throws Exception {
    String jwt = validToken();
    String compressed = compress(jwt);
    Observed result = request("/jwt", "Bearer " + compressed);

    assertEquals(200, result.status());
    assertEquals("ExtendedJWTAuthHandlerTest", result.user().principal().getString("aid"));
    assertEquals(jwt, result.user().principal().getString("access_token"));
    //The principal keeps the token as it was received
    assertEquals(compressed, result.user().principal().getString("jwt"));
  }

  @Test
  void anonymousAccessWithDummyAuth() throws Exception {
    Observed result = request("/dummy", null);

    assertEquals(200, result.status());
    JsonObject principal = result.user().principal().copy();
    String anonymousJwt = (String) principal.remove("jwt");
    assertEquals(2, anonymousJwt.chars().filter(c -> c == '.').count(), "The anonymous principal carries a generated JWT");
    assertEquals(JsonObject.mapFrom(JwtGenerator.readTokenPayload("/auth/dummyJwt.json", false)), principal);
    assertEquals("ANONYMOUS", principal.getString("aid"));
    assertEquals(true, principal.getBoolean("skipAuth"));
  }

  @Test
  void validBearerTokenWithDummyAuth() throws Exception {
    String jwt = validToken();
    Observed result = request("/dummy", "Bearer " + jwt);

    assertEquals(200, result.status());
    assertEquals("ExtendedJWTAuthHandlerTest", result.user().principal().getString("aid"));
    assertEquals(jwt, result.user().principal().getString("jwt"));
  }

  @Test
  void noTokenWithJwtAuth() throws Exception {
    assertUnauthorized(request("/jwt", null),
        "io.vertx.ext.web.handler.HttpException(401): Unauthorized",
        "io.vertx.ext.web.handler.HttpException(401): Unauthorized");
  }

  @Test
  void invalidSignature() throws Exception {
    String[] a = validToken().split("\\.");
    String[] b = token(1999999999).split("\\.");
    assertUnauthorized(request("/jwt", "Bearer " + a[0] + "." + a[1] + "." + b[2]),
        "io.vertx.ext.web.handler.HttpException(401): Unauthorized",
        "io.vertx.ext.web.handler.HttpException(401): Unauthorized",
        "Signature verification failed");
  }

  @Test
  void expiredToken() throws Exception {
    assertUnauthorized(request("/jwt", "Bearer " + token(1000)),
        "io.vertx.ext.web.handler.HttpException(401): Unauthorized",
        "io.vertx.ext.web.handler.HttpException(401): Unauthorized",
        "Invalid JWT token: token expired.");
  }

  @Test
  void garbageWithoutDots() throws Exception {
    assertUnauthorized(request("/jwt", "Bearer notAToken"),
        "io.vertx.ext.web.handler.HttpException(401, Wrong auth credentials format.): Unauthorized",
        "java.lang.IllegalArgumentException: Last unit does not have enough valid bits");
  }

  @Test
  void fourSegments() throws Exception {
    //Not a JWT (not exactly two dots), so the handler tries to decompress it
    assertUnauthorized(request("/jwt", "Bearer a.b.c.d"),
        "io.vertx.ext.web.handler.HttpException(401, Wrong auth credentials format.): Unauthorized",
        "java.lang.IllegalArgumentException: Illegal base64 character 2e");
  }

  @Test
  void compressedFourSegments() throws Exception {
    assertUnauthorized(request("/jwt", "Bearer " + compress("a.b.c.d")),
        "io.vertx.ext.web.handler.HttpException(401): Unauthorized",
        "io.vertx.ext.web.handler.HttpException(400, Too many segments in token): Bad Request");
  }

  @Test
  void invalidCharacter() throws Exception {
    assertUnauthorized(request("/jwt", "Bearer a.b$.c"),
        "io.vertx.ext.web.handler.HttpException(401): Unauthorized",
        "io.vertx.ext.web.handler.HttpException(400, Invalid character in token: 36): Bad Request");
  }

  @Test
  void basicScheme() throws Exception {
    assertUnauthorized(request("/jwt", "Basic xyz"),
        "io.vertx.ext.web.handler.HttpException(401): Unauthorized",
        "io.vertx.ext.web.handler.HttpException(401): Unauthorized");
  }

  @Test
  void sameTokenTwiceReturnsTheCachedUser() throws Exception {
    String jwt = validToken();
    Observed first = request("/jwt", "Bearer " + jwt);
    Observed second = request("/jwt", "Bearer " + jwt);

    assertEquals(200, first.status());
    assertEquals(200, second.status());
    assertSame(first.user(), second.user());
  }
}

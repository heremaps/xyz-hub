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

package com.here.xyz.hub.connectors;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.hub.Config;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.RequestOptions;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetClientOptions;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetServerOptions;
import io.vertx.core.net.NetSocket;
import io.vertx.core.net.PemTrustOptions;
import io.vertx.core.net.PfxOptions;
import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import javax.net.ssl.SSLHandshakeException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Pins the TLS hostname verification of the Hub's clients as observed with Vert.x 4.5: the HTTP client (options as in
 * HTTPFunctionClient) verifies the host name, the Redis NetClients (options as in RedisCacheClient and RedisMessageBroker) do not.
 * The servers use a self-signed certificate for "localhost" without subject alternative names, created with the JDK's keytool
 * (SelfSignedCertificate needs BouncyCastle or JDK internals, neither is available to the tests).
 */
class TlsHostnameVerificationTest {

  private static final String PASSWORD = "changeit";

  @TempDir
  static File tempDir;

  private static Vertx vertx;
  private static PfxOptions keyCertOptions;
  private static PemTrustOptions trustOptions;
  private static HttpServer httpsServer;
  private static NetServer tlsServer;

  @BeforeAll
  static void setUpAll() throws Exception {
    vertx = Vertx.vertx();
    createCertificate();
    httpsServer = await(vertx.createHttpServer(new HttpServerOptions().setSsl(true).setKeyCertOptions(keyCertOptions))
        .requestHandler(req -> req.response().end("ok"))
        .listen(0, "127.0.0.1"));
    tlsServer = await(vertx.createNetServer(new NetServerOptions().setSsl(true).setKeyCertOptions(keyCertOptions))
        .connectHandler(socket -> socket.handler(data -> socket.write("+PONG\r\n")))
        .listen(0, "127.0.0.1"));
  }

  @AfterAll
  static void tearDownAll() throws Exception {
    await(vertx.close());
  }

  private static void createCertificate() throws Exception {
    String keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
    File keyStore = new File(tempDir, "localhost.p12");
    File certificate = new File(tempDir, "localhost.pem");
    run(keytool, "-genkeypair", "-alias", "localhost", "-keyalg", "RSA", "-keysize", "2048", "-dname", "CN=localhost",
        "-validity", "2", "-storetype", "PKCS12", "-keystore", keyStore.getAbsolutePath(), "-storepass", PASSWORD, "-keypass", PASSWORD);
    run(keytool, "-exportcert", "-rfc", "-alias", "localhost", "-keystore", keyStore.getAbsolutePath(), "-storepass", PASSWORD,
        "-file", certificate.getAbsolutePath());
    keyCertOptions = new PfxOptions().setPath(keyStore.getAbsolutePath()).setPassword(PASSWORD);
    trustOptions = new PemTrustOptions().addCertPath(certificate.getAbsolutePath());
  }

  private static void run(String... command) throws Exception {
    Process process = new ProcessBuilder(List.of(command)).redirectErrorStream(true).start();
    String output = new String(process.getInputStream().readAllBytes());
    assertEquals(0, process.waitFor(), () -> String.join(" ", command) + ": " + output);
  }

  private static HttpClient httpClient() {
    Config configuration = new Config();
    return vertx.createHttpClient(new HttpClientOptions()
        .setTcpKeepAlive(configuration.HTTP_CLIENT_TCP_KEEPALIVE)
        .setIdleTimeout(configuration.HTTP_CLIENT_IDLE_TIMEOUT)
        .setTcpQuickAck(true)
        .setTcpFastOpen(true)
        .setPipelining(configuration.HTTP_CLIENT_PIPELINING)
        .setTrustOptions(trustOptions));
  }

  private static Future<String> get(HttpClient client, String host) {
    return client.request(new RequestOptions().setMethod(HttpMethod.GET)
            .setAbsoluteURI("https://" + host + ":" + httpsServer.actualPort() + "/"))
        .compose(HttpClientRequest::send)
        .compose(res -> res.body())
        .map(Buffer::toString);
  }

  //Options as in RedisCacheClient
  private static NetClientOptions redisCacheClientOptions() {
    return new NetClientOptions()
        .setHostnameVerificationAlgorithm("")
        .setTcpKeepAlive(true)
        .setIdleTimeout(30)
        .setConnectTimeout(2000);
  }

  private static String ping(NetClientOptions options, String host) throws Exception {
    NetClient client = vertx.createNetClient(options);
    try {
      NetSocket socket = await(client.connect(tlsServer.actualPort(), host));
      Promise<Buffer> reply = Promise.promise();
      socket.handler(reply::tryComplete);
      await(socket.write("PING\r\n"));
      String result = await(reply.future()).toString();
      await(socket.close());
      return result;
    }
    finally {
      await(client.close());
    }
  }

  @Test
  void httpClientVerifiesTheHostName() throws Exception {
    HttpClient client = httpClient();
    try {
      assertEquals("ok", await(get(client, "localhost")));

      ExecutionException e = assertThrows(ExecutionException.class, () -> await(get(client, "127.0.0.1")));
      SSLHandshakeException handshakeException = assertInstanceOf(SSLHandshakeException.class, e.getCause());
      List<String> types = new ArrayList<>();
      List<String> messages = new ArrayList<>();
      for (Throwable t = handshakeException; t != null; t = t.getCause()) {
        types.add(t.getClass().getName());
        messages.add(t.getMessage());
      }
      assertEquals(List.of("javax.net.ssl.SSLHandshakeException", "javax.net.ssl.SSLHandshakeException",
          "java.security.cert.CertificateException"), types);
      assertEquals("Failed to create SSL connection", messages.get(0));
      //Newer JDK 17 updates prefix the alert, e.g. "(certificate_unknown) No subject alternative names present"
      assertTrue(messages.get(1).endsWith("No subject alternative names present"), messages.get(1));
      assertEquals("No subject alternative names present", messages.get(2));
    }
    finally {
      await(client.close());
    }
  }

  @Test
  void redisMessageBrokerClientDoesNotVerifyTheHostName() throws Exception {
    //Shape of RedisMessageBroker#getClientConfig
    assertEquals("+PONG\r\n", ping(redisCacheClientOptions().setSsl(true).setTrustAll(true), "127.0.0.1"));
  }

  @Test
  void redisCacheClientOptionsDoNotVerifyTheHostName() throws Exception {
    //The certificate is trusted, but issued for "localhost"
    assertEquals("+PONG\r\n", ping(redisCacheClientOptions().setSsl(true).setTrustOptions(trustOptions), "127.0.0.1"));
  }

  @Test
  void netClientWithHttpsAlgorithmVerifiesTheHostName() {
    NetClientOptions options = redisCacheClientOptions().setSsl(true).setTrustOptions(trustOptions)
        .setHostnameVerificationAlgorithm("HTTPS");
    ExecutionException e = assertThrows(ExecutionException.class, () -> ping(options, "127.0.0.1"));
    assertInstanceOf(SSLHandshakeException.class, e.getCause());
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }
}

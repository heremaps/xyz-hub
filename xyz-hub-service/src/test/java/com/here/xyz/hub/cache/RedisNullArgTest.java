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

package com.here.xyz.hub.cache;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.hub.Config;
import com.here.xyz.hub.Service;
import com.here.xyz.util.service.Core;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetServer;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Pins how {@link RedisCacheClient} sends null keys and values with Vert.x 4.5: the Redis client encodes a null argument as the bulk
 * string "null". A fake RESP server on localhost records the received commands.
 */
class RedisNullArgTest {

  private static final String NULL_BULK = "$4\r\nnull\r\n";

  private static final List<List<String>> commands = new CopyOnWriteArrayList<>();
  private static final StringBuffer received = new StringBuffer();

  private static Config previousConfiguration;
  private static Vertx previousVertx;
  private static CacheClient previousInstance;
  private static Vertx vertx;
  private static NetServer server;
  private static RedisCacheClient client;

  @BeforeAll
  static void setUpAll() throws Exception {
    previousVertx = Core.vertx;
    Core.vertx = vertx = Vertx.vertx();
    server = await(vertx.createNetServer().connectHandler(socket -> {
      StringBuilder pending = new StringBuilder();
      socket.handler(data -> {
        String chunk = data.toString(StandardCharsets.ISO_8859_1);
        received.append(chunk);
        pending.append(chunk);
        List<String> command;
        while ((command = parseCommand(pending)) != null) {
          commands.add(command);
          socket.write(reply(command.get(0)));
        }
      });
    }).listen(0, "localhost"));

    previousConfiguration = Service.configuration;
    Config config = new Config();
    config.XYZ_HUB_REDIS_URI = "redis://localhost:" + server.actualPort();
    Service.configuration = config;

    previousInstance = setInstance(null);
    client = assertInstanceOf(RedisCacheClient.class, RedisCacheClient.getInstance());
  }

  @AfterAll
  static void tearDownAll() throws Exception {
    client.shutdown();
    setInstance(previousInstance);
    Service.configuration = previousConfiguration;
    Core.vertx = previousVertx;
    await(vertx.close());
  }

  private static CacheClient setInstance(CacheClient instance) throws ReflectiveOperationException {
    Field field = RedisCacheClient.class.getDeclaredField("instance");
    field.setAccessible(true);
    CacheClient previous = (CacheClient) field.get(null);
    field.set(null, instance);
    return previous;
  }

  private static Buffer reply(String command) {
    return Buffer.buffer(switch (command.toUpperCase()) {
      case "GET" -> "$-1\r\n";
      case "DEL" -> ":0\r\n";
      //RESP3 map as a real Redis answers HELLO 3 (Vert.x 5 reads its "server" entry)
      case "HELLO" -> "%1\r\n+server\r\n+redis\r\n";
      default -> "+OK\r\n";
    });
  }

  /**
   * Removes one complete RESP command (an array of bulk strings) from the start of the pending input.
   *
   * @return The command and its arguments or null if the input does not contain a complete command yet
   */
  private static List<String> parseCommand(StringBuilder pending) {
    int pos = 0;
    int lineEnd = pending.indexOf("\r\n", pos);
    if (lineEnd < 0)
      return null;
    if (pending.charAt(0) != '*')
      throw new IllegalStateException("Unexpected input: " + pending);
    int count = Integer.parseInt(pending.substring(1, lineEnd));
    pos = lineEnd + 2;
    List<String> command = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      lineEnd = pending.indexOf("\r\n", pos);
      if (lineEnd < 0)
        return null;
      if (pending.charAt(pos) != '$')
        throw new IllegalStateException("Unexpected input: " + pending);
      int length = Integer.parseInt(pending.substring(pos + 1, lineEnd));
      int dataStart = lineEnd + 2;
      if (pending.length() < dataStart + length + 2)
        return null;
      String value = pending.substring(dataStart, dataStart + length);
      //Command names are case-insensitive in RESP
      command.add(i == 0 ? value.toUpperCase() : value);
      pos = dataStart + length + 2;
    }
    pending.delete(0, pos);
    return command;
  }

  @Test
  void nullKeyOfGet() throws Exception {
    assertNull(await(client.get(null)));
    assertTrue(commands.contains(List.of("GET", "null")), () -> "Received commands: " + commands);
    assertTrue(receivedContains("*2\r\n$3\r\nGET\r\n" + NULL_BULK), () -> "Received: " + received);
  }

  @Test
  void nullValueOfSet() throws Exception {
    await(client.setAsync("k", null, 10));
    assertTrue(commands.contains(List.of("SET", "k", "null", "EX", "10")), () -> "Received commands: " + commands);
    assertTrue(receivedContains("*5\r\n$3\r\nSET\r\n$1\r\nk\r\n" + NULL_BULK + "$2\r\nEX\r\n$2\r\n10\r\n"),
        () -> "Received: " + received);
  }

  @Test
  void nullKeyOfRemove() throws Exception {
    client.remove(null);
    awaitCondition(() -> commands.contains(List.of("DEL", "null")));
    assertTrue(receivedContains("*2\r\n$3\r\nDEL\r\n" + NULL_BULK), () -> "Received: " + received);
  }

  //Command names are case-insensitive in RESP
  private static boolean receivedContains(String bytes) {
    return received.toString().toUpperCase().contains(bytes.toUpperCase());
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(10, SECONDS);
  }

  private static void awaitCondition(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, () -> "Condition not reached. Received commands: " + commands);
      Thread.sleep(10);
    }
  }
}

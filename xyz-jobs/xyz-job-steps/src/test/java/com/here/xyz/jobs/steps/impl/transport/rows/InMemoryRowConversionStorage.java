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

package com.here.xyz.jobs.steps.impl.transport.rows;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * A {@link RowConversionStorage} in memory that records its calls and can fail them, for the tests of the worker and the
 * coordinator.
 */
class InMemoryRowConversionStorage implements RowConversionStorage {
  record Stored(byte[] content, String eTag, long lastModified) {}

  final NavigableMap<String, Stored> objects = new ConcurrentSkipListMap<>();
  final List<String> calls = Collections.synchronizedList(new ArrayList<>());
  private final Map<String, Failure> failures = new ConcurrentHashMap<>();
  private final LongSupplier clock;
  /**
   * Called with the key and the bytes of each write into an upload, e.g. to move a fake clock.
   */
  volatile BiConsumer<String, Integer> onUploadWrite = (key, bytes) -> {};
  /**
   * Called with the key after an upload completed.
   */
  volatile java.util.function.Consumer<String> onUploadClose = key -> {};

  private record Failure(String operation, AtomicInteger remaining, Supplier<RuntimeException> error) {}

  InMemoryRowConversionStorage(LongSupplier clock) {
    this.clock = clock;
  }

  /**
   * Lets the next {@code times} calls of the operation ({@code read}, {@code readFrom}, {@code write}, {@code exists}) on the
   * object fail with the error.
   */
  void fail(String operation, String bucket, String key, int times, Supplier<RuntimeException> error) {
    failures.put(operation + " " + bucket + "/" + key, new Failure(operation, new AtomicInteger(times), error));
  }

  static S3Exception s3Error(int status) {
    return (S3Exception) S3Exception.builder().statusCode(status).message("HTTP " + status).build();
  }

  void put(String bucket, String key, byte[] content) {
    objects.put(bucket + "/" + key, new Stored(content, eTag(content), clock.getAsLong()));
  }

  void put(String bucket, String key, String content) {
    put(bucket, key, content.getBytes(UTF_8));
  }

  byte[] content(String bucket, String key) {
    Stored object = objects.get(bucket + "/" + key);
    return object == null ? null : object.content();
  }

  String text(String bucket, String key) {
    byte[] content = content(bucket, key);
    return content == null ? null : new String(content, UTF_8);
  }

  boolean has(String bucket, String key) {
    return objects.containsKey(bucket + "/" + key);
  }

  /**
   * @return The keys of the bucket under the prefix, without the bucket
   */
  List<String> keys(String bucket, String prefix) {
    String from = bucket + "/" + prefix;
    return objects.subMap(from, true, from + Character.MAX_VALUE, true).keySet().stream()
        .map(key -> key.substring(bucket.length() + 1)).toList();
  }

  long count(String operation) {
    synchronized (calls) {
      return calls.stream().filter(call -> call.startsWith(operation + " ")).count();
    }
  }

  boolean called(String operation, String bucket, String key) {
    return calls.contains(operation + " " + bucket + "/" + key);
  }

  private void call(String operation, String bucket, String key) {
    calls.add(operation + " " + bucket + "/" + key);
    Failure failure = failures.get(operation + " " + bucket + "/" + key);
    if (failure != null && failure.remaining().getAndDecrement() > 0)
      throw failure.error().get();
  }

  @Override
  public byte[] read(String bucket, String key) {
    call("read", bucket, key);
    Stored object = objects.get(bucket + "/" + key);
    if (object == null)
      throw NoSuchKeyException.builder().statusCode(404).message("The specified key does not exist.").build();
    return object.content();
  }

  @Override
  public boolean exists(String bucket, String key) {
    call("exists", bucket, key);
    return objects.containsKey(bucket + "/" + key);
  }

  final AtomicInteger concurrentWrites = new AtomicInteger();
  final AtomicInteger maxConcurrentWrites = new AtomicInteger();

  @Override
  public void write(String bucket, String key, byte[] content) {
    maxConcurrentWrites.accumulateAndGet(concurrentWrites.incrementAndGet(), Math::max);
    try {
      call("write", bucket, key);
      put(bucket, key, content);
    }
    finally {
      concurrentWrites.decrementAndGet();
    }
  }

  @Override
  public InputStream readFrom(String bucket, String key, long offset) {
    call("readFrom", bucket, key);
    byte[] content = read(bucket, key);
    return new ByteArrayInputStream(content, (int) offset, content.length - (int) offset);
  }

  /**
   * The uploads that were started and neither completed nor aborted, by their keys with the bucket.
   */
  final java.util.Set<String> openUploads = ConcurrentHashMap.newKeySet();

  @Override
  public List<StoredObject> list(String bucket, String prefix) {
    call("list", bucket, prefix);
    String from = bucket + "/" + prefix;
    return objects.subMap(from, true, from + Character.MAX_VALUE, true).entrySet().stream()
        .map(entry -> new StoredObject(entry.getKey().substring(bucket.length() + 1), entry.getValue().content().length,
            entry.getValue().eTag(), entry.getValue().lastModified())).toList();
  }

  @Override
  public Listing listShallow(String bucket, String prefix) {
    call("listShallow", bucket, prefix);
    List<StoredObject> direct = new ArrayList<>();
    java.util.TreeSet<String> prefixes = new java.util.TreeSet<>();
    for (StoredObject object : list(bucket, prefix)) {
      String rest = object.key().substring(prefix.length());
      int slash = rest.indexOf('/');
      if (slash < 0)
        direct.add(object);
      else
        prefixes.add(prefix + rest.substring(0, slash + 1));
    }
    return new Listing(direct, new ArrayList<>(prefixes));
  }

  @Override
  public void deleteFolder(String bucket, String prefix) {
    call("deleteFolder", bucket, prefix);
    for (StoredObject object : list(bucket, prefix))
      objects.remove(bucket + "/" + object.key());
  }

  @Override
  public int abortMultipartUploads(String bucket, String prefix) {
    call("abortMultipartUploads", bucket, prefix);
    List<String> aborted = openUploads.stream().filter(key -> key.startsWith(bucket + "/" + prefix)).toList();
    openUploads.removeAll(aborted);
    return aborted.size();
  }

  @Override
  public Upload upload(String bucket, String key, int partBytes, int partsInFlight) {
    calls.add("upload " + bucket + "/" + key);
    openUploads.add(bucket + "/" + key);
    return new Upload() {
      private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
      private boolean closed;
      private String eTag;

      @Override
      public void write(int b) throws IOException {
        write(new byte[] {(byte) b}, 0, 1);
      }

      @Override
      public void write(byte[] b, int off, int len) throws IOException {
        if (closed)
          throw new IOException("closed");
        buffer.write(b, off, len);
        onUploadWrite.accept(key, len);
      }

      @Override
      public void close() {
        if (closed)
          return;
        closed = true;
        openUploads.remove(bucket + "/" + key);
        if (buffer.size() > 0) {
          put(bucket, key, buffer.toByteArray());
          eTag = objects.get(bucket + "/" + key).eTag();
        }
        onUploadClose.accept(key);
      }

      @Override
      public void abort() {
        closed = true;
        openUploads.remove(bucket + "/" + key);
      }

      @Override
      public String eTag() {
        return eTag;
      }

      @Override
      public long bytesWritten() {
        return buffer.size();
      }
    };
  }

  static String eTag(byte[] content) {
    try {
      return "\"" + HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(content)) + "\"";
    }
    catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }
}

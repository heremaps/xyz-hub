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

package com.here.xyz.iceberg;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;

/**
 * An S3 client which serves the objects of a bucket from local files (the key is the absolute path without its leading slash)
 * and records every request, for tests. A GET waits {@code latencyMillis} before it returns, like the first byte of an S3 GET.
 */
final class RecordingS3Client implements S3Client {

  /**
   * A GET of an object.
   *
   * @param range The Range header: {@code bytes=a-b} is a bounded read, {@code bytes=a-} an open-ended one (the sequential stream
   *     of Iceberg's S3InputStream) and {@code bytes=-n} a read of the last n bytes
   */
  static final class Get {
    final String key;
    final String range;
    final long responseBytes;
    volatile long consumedBytes;
    volatile boolean aborted;

    private Get(String key, String range, long responseBytes) {
      this.key = key;
      this.range = range;
      this.responseBytes = responseBytes;
    }

    boolean bounded() {
      return range == null || !range.endsWith("-");
    }

    @Override
    public String toString() {
      return key.substring(key.lastIndexOf('/') + 1) + " " + range + " (" + responseBytes + " bytes" + (aborted ? ", aborted" : "") + ")";
    }
  }

  private final List<Get> gets = new ArrayList<>();
  private final long latencyMillis;

  RecordingS3Client(long latencyMillis) {
    this.latencyMillis = latencyMillis;
  }

  /**
   * The GETs so far, in the order they started.
   */
  synchronized List<Get> gets() {
    return List.copyOf(gets);
  }

  synchronized void clear() {
    gets.clear();
  }

  @Override
  public <ReturnT> ReturnT getObject(GetObjectRequest request, ResponseTransformer<GetObjectResponse, ReturnT> transformer) {
    byte[] object = read(request.key());
    long[] range = range(request.range(), object.length);
    byte[] body = Arrays.copyOfRange(object, (int) range[0], (int) range[1]);
    Get get = new Get(request.key(), request.range(), body.length);
    synchronized (this) {
      gets.add(get);
    }
    if (latencyMillis > 0) {
      try {
        Thread.sleep(latencyMillis);
      }
      catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
    InputStream counting = new ByteArrayInputStream(body) {
      @Override
      public synchronized int read() {
        int b = super.read();
        if (b >= 0)
          get.consumedBytes++;
        return b;
      }

      @Override
      public synchronized int read(byte[] b, int off, int len) {
        int n = super.read(b, off, len);
        if (n > 0)
          get.consumedBytes += n;
        return n;
      }
    };
    GetObjectResponse response = GetObjectResponse.builder()
        .contentLength((long) body.length)
        .contentRange("bytes " + range[0] + "-" + (range[1] - 1) + "/" + object.length)
        .build();
    try {
      return transformer.transform(response, AbortableInputStream.create(counting, () -> get.aborted = true));
    }
    catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  public HeadObjectResponse headObject(HeadObjectRequest request) {
    return HeadObjectResponse.builder().contentLength((long) read(request.key()).length).build();
  }

  @Override
  public ResponseInputStream<GetObjectResponse> getObject(GetObjectRequest request) {
    return getObject(request, ResponseTransformer.toInputStream());
  }

  @Override
  public String serviceName() {
    return SERVICE_NAME;
  }

  @Override
  public void close() {}

  private static byte[] read(String key) {
    try {
      return Files.readAllBytes(Path.of("/" + key));
    }
    catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * @return {start, end (exclusive)}
   */
  private static long[] range(String header, long length) {
    if (header == null)
      return new long[] {0, length};
    String spec = header.substring("bytes=".length());
    int dash = spec.indexOf('-');
    if (dash == 0)
      return new long[] {Math.max(0, length - Long.parseLong(spec.substring(1))), length};
    long start = Long.parseLong(spec.substring(0, dash));
    long end = dash == spec.length() - 1 ? length : Math.min(length, Long.parseLong(spec.substring(dash + 1)) + 1);
    return new long[] {start, end};
  }
}

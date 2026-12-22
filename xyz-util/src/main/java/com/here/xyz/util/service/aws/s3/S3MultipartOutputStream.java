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

package com.here.xyz.util.service.aws.s3;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;

/**
 * Writes one S3 object as a multipart upload, without holding the whole object in memory.
 *
 * <p>The stream buffers {@code partBytes} and uploads each full buffer as one part. At most {@code maxPartsInFlight} parts are
 * uploaded at the same time; a write that would start one more waits for the oldest. {@link #close()} uploads the rest and
 * completes the upload. An object that fits into one buffer is written with a single {@code PutObject} instead, and a stream
 * without any byte written writes no object at all.</p>
 *
 * <p>{@link #abort()}, and any failed part, abort the multipart upload, so that no stored parts are left behind. After a failed
 * part, the next {@link #write} or {@link #close()} throws the failure.</p>
 *
 * <p>Not thread-safe: one writer per stream.</p>
 */
public class S3MultipartOutputStream extends OutputStream {
  private static final Logger logger = LogManager.getLogger();
  private static final ExecutorService PART_UPLOADS = Executors.newCachedThreadPool(runnable -> {
    Thread thread = new Thread(runnable, "s3-multipart-upload");
    thread.setDaemon(true);
    return thread;
  });
  private final software.amazon.awssdk.services.s3.S3Client client;
  private final String bucket;
  private final String key;
  private final int partBytes;
  private final int maxPartsInFlight;
  private final Deque<Future<CompletedPart>> partsInFlight = new ArrayDeque<>();
  private final List<CompletedPart> completedParts = new ArrayList<>();
  private byte[] buffer;
  private int buffered;
  private int nextPartNumber = 1;
  private String uploadId;
  private long bytesWritten;
  private String eTag;
  private boolean closed;
  private IOException failure;

  public S3MultipartOutputStream(software.amazon.awssdk.services.s3.S3Client client, String bucket, String key, int partBytes,
      int maxPartsInFlight) {
    if (partBytes <= 0 || maxPartsInFlight <= 0)
      throw new IllegalArgumentException("The part size and the parts in flight must be positive.");
    this.client = client;
    this.bucket = bucket;
    this.key = key;
    this.partBytes = partBytes;
    this.maxPartsInFlight = maxPartsInFlight;
  }

  @Override
  public void write(int b) throws IOException {
    write(new byte[] {(byte) b}, 0, 1);
  }

  @Override
  public void write(byte[] bytes, int offset, int length) throws IOException {
    checkOpen();
    while (length > 0) {
      if (buffer == null)
        buffer = new byte[partBytes];
      int chunk = Math.min(length, partBytes - buffered);
      System.arraycopy(bytes, offset, buffer, buffered, chunk);
      buffered += chunk;
      bytesWritten += chunk;
      offset += chunk;
      length -= chunk;
      if (buffered == partBytes)
        uploadBufferAsPart();
    }
  }

  /**
   * Uploads the rest and completes the object. Does nothing if the stream was aborted or closed before.
   *
   * @throws IOException If a part or the completion failed; the upload is aborted then
   */
  @Override
  public void close() throws IOException {
    if (closed)
      return;
    checkOpen();
    try {
      if (uploadId == null) {
        if (buffered > 0)
          eTag = client.putObject(PutObjectRequest.builder().bucket(bucket).key(key).contentLength((long) buffered).build(),
              RequestBody.fromBytes(buffered == buffer.length ? buffer : Arrays.copyOf(buffer, buffered))).eTag();
      }
      else {
        if (buffered > 0)
          uploadBufferAsPart();
        while (!partsInFlight.isEmpty())
          completedParts.add(await(partsInFlight.poll()));
        eTag = client.completeMultipartUpload(CompleteMultipartUploadRequest.builder().bucket(bucket).key(key).uploadId(uploadId)
            .multipartUpload(CompletedMultipartUpload.builder().parts(completedParts).build()).build()).eTag();
      }
      closed = true;
      buffer = null;
    }
    catch (IOException | RuntimeException e) {
      abortQuietly();
      throw e instanceof IOException ioException ? ioException : new IOException("Error completing the upload of " + key, e);
    }
  }

  /**
   * Aborts the multipart upload, if one was started, and drops what was buffered. No object is written. Idempotent.
   */
  public void abort() {
    if (closed)
      return;
    abortQuietly();
  }

  /**
   * @return The ETag of the written object as S3 returned it, or null if no object was written (nothing written, or not closed)
   */
  public String getETag() {
    return eTag;
  }

  /**
   * @return The number of bytes written into this stream so far
   */
  public long getBytesWritten() {
    return bytesWritten;
  }

  private void uploadBufferAsPart() throws IOException {
    if (uploadId == null)
      uploadId = client.createMultipartUpload(CreateMultipartUploadRequest.builder().bucket(bucket).key(key).build()).uploadId();
    while (partsInFlight.size() >= maxPartsInFlight)
      completedParts.add(await(partsInFlight.poll()));
    final byte[] part = buffered == buffer.length ? buffer : Arrays.copyOf(buffer, buffered);
    final int partNumber = nextPartNumber++;
    final String id = uploadId;
    partsInFlight.add(CompletableFuture.supplyAsync(() -> CompletedPart.builder()
        .partNumber(partNumber)
        .eTag(client.uploadPart(UploadPartRequest.builder().bucket(bucket).key(key).uploadId(id).partNumber(partNumber)
            .contentLength((long) part.length).build(), RequestBody.fromBytes(part)).eTag())
        .build(), PART_UPLOADS));
    //A new buffer for the next part: the uploading one is still read by the part upload
    buffer = null;
    buffered = 0;
  }

  private CompletedPart await(Future<CompletedPart> part) throws IOException {
    try {
      return part.get();
    }
    catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      failure = new InterruptedIOException("Interrupted while uploading a part of " + key);
    }
    catch (ExecutionException e) {
      failure = new IOException("Error uploading a part of " + key, e.getCause());
    }
    abortQuietly();
    throw failure;
  }

  private void checkOpen() throws IOException {
    if (failure != null)
      throw failure;
    if (closed)
      throw new IOException("The upload of " + key + " was closed or aborted already.");
  }

  private void abortQuietly() {
    closed = true;
    buffer = null;
    //A part that is still uploading could be stored after the abort, so the abort waits for the parts in flight
    for (Future<CompletedPart> part : partsInFlight)
      try {
        part.get();
      }
      catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
      catch (ExecutionException ignore) {}
    partsInFlight.clear();
    if (uploadId == null)
      return;
    try {
      client.abortMultipartUpload(AbortMultipartUploadRequest.builder().bucket(bucket).key(key).uploadId(uploadId).build());
    }
    catch (RuntimeException e) {
      //The stored parts are removed by the abort of the open uploads of the prefix or by the lifecycle rule of the bucket
      logger.warn("Could not abort the multipart upload {} of {}", uploadId, key, e);
    }
  }
}

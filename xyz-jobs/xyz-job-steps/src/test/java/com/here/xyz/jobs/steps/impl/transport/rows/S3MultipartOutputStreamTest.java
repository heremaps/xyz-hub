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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.util.S3Client;
import com.here.xyz.jobs.util.test.StepTestBase;
import com.here.xyz.util.service.aws.AwsClientFactoryBase;
import com.here.xyz.util.service.aws.s3.S3MultipartOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.ListMultipartUploadsRequest;
import software.amazon.awssdk.services.s3.model.MultipartUpload;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

/**
 * The multipart upload stream and the abort of open uploads of {@link com.here.xyz.util.service.aws.s3.S3Client}, against the
 * local S3.
 */
public class S3MultipartOutputStreamTest extends StepTestBase {
  private static final int PART_BYTES = 5 * 1024 * 1024;
  private final String prefix = getClass().getSimpleName() + "_" + com.here.xyz.util.Random.randomAlpha(5) + "/";
  private final S3Client s3 = S3Client.getInstance();
  private final software.amazon.awssdk.services.s3.S3Client sdkClient = AwsClientFactoryBase.s3(Config.instance.AWS_REGION).build();

  @AfterEach
  public void cleanUp() {
    s3.abortMultipartUploads(prefix);
    cleanS3Files(prefix);
  }

  @Test
  public void streamOfTwoAndAHalfPartsWritesOneObject() throws IOException {
    byte[] content = randomBytes(PART_BYTES * 5 / 2);
    S3MultipartOutputStream stream = s3.multipartOutputStream(prefix + "object", PART_BYTES, 2);
    //Uneven writes, so that the writes cross the part boundaries
    for (int offset = 0; offset < content.length; offset += 1_000_003)
      stream.write(content, offset, Math.min(1_000_003, content.length - offset));
    stream.close();

    assertArrayEquals(content, s3.loadObjectContent(prefix + "object"));
    assertEquals(s3.loadMetadata(prefix + "object").eTag(), stream.getETag());
    assertTrue(stream.getETag().endsWith("-3\""), "Three parts expected, the ETag is " + stream.getETag());
    assertTrue(openUploads(prefix).isEmpty());
  }

  @Test
  public void emptyStreamWritesNoObject() throws IOException {
    S3MultipartOutputStream stream = s3.multipartOutputStream(prefix + "empty", PART_BYTES, 2);
    stream.close();

    assertNull(stream.getETag());
    assertThrows(NoSuchKeyException.class, () -> s3.loadMetadata(prefix + "empty"));
  }

  @Test
  public void abortLeavesNoObjectAndNoOpenUpload() throws IOException {
    S3MultipartOutputStream stream = s3.multipartOutputStream(prefix + "aborted", PART_BYTES, 2);
    stream.write(randomBytes(PART_BYTES + 10));
    assertEquals(1, openUploads(prefix).size(), "The first full part must have started the upload");

    stream.abort();
    stream.close();

    assertThrows(NoSuchKeyException.class, () -> s3.loadMetadata(prefix + "aborted"));
    assertTrue(openUploads(prefix).isEmpty());
  }

  @Test
  public void failingPartAbortsTheUpload() {
    FailingPartClient client = new FailingPartClient();
    S3MultipartOutputStream stream = new S3MultipartOutputStream(client, "bucket", "key", 10, 1);

    //The first part fails in the background, the second write waits for it and throws
    assertThrows(IOException.class, () -> {
      stream.write(new byte[10]);
      stream.write(new byte[10]);
    });
    assertEquals(List.of("upload-1"), client.abortedUploads);
    assertThrows(IOException.class, () -> stream.write(new byte[1]));
  }

  @Test
  public void abortMultipartUploadsAbortsOnlyThePrefix() throws IOException {
    String otherPrefix = prefix.substring(0, prefix.length() - 1) + "_other/";
    openUpload(prefix + "a");
    openUpload(prefix + "sub/b");
    openUpload(otherPrefix + "c");
    try {
      assertEquals(2, s3.abortMultipartUploads(prefix));

      assertTrue(openUploads(prefix).isEmpty());
      assertEquals(List.of(otherPrefix + "c"), openUploads(otherPrefix));
    }
    finally {
      s3.abortMultipartUploads(otherPrefix);
    }
  }

  private void openUpload(String key) throws IOException {
    //A full part starts the upload, the stream is never closed
    s3.multipartOutputStream(key, PART_BYTES, 1).write(new byte[PART_BYTES]);
  }

  private List<String> openUploads(String prefix) {
    return sdkClient.listMultipartUploads(ListMultipartUploadsRequest.builder().bucket(Config.instance.JOBS_S3_BUCKET).prefix(prefix)
        .build()).uploads().stream().map(MultipartUpload::key).toList();
  }

  private static byte[] randomBytes(int length) {
    byte[] bytes = new byte[length];
    new Random(length).nextBytes(bytes);
    return bytes;
  }

  private static class FailingPartClient implements software.amazon.awssdk.services.s3.S3Client {
    final List<String> abortedUploads = new ArrayList<>();

    @Override
    public CreateMultipartUploadResponse createMultipartUpload(CreateMultipartUploadRequest request) {
      return CreateMultipartUploadResponse.builder().uploadId("upload-1").build();
    }

    @Override
    public UploadPartResponse uploadPart(UploadPartRequest request, RequestBody body) {
      throw S3Exception.builder().statusCode(503).message("Slow Down").build();
    }

    @Override
    public synchronized AbortMultipartUploadResponse abortMultipartUpload(AbortMultipartUploadRequest request) {
      abortedUploads.add(request.uploadId());
      return AbortMultipartUploadResponse.builder().build();
    }

    @Override
    public String serviceName() {
      return "s3";
    }

    @Override
    public void close() {}
  }
}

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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.util.S3Client;
import com.here.xyz.jobs.util.test.StepTestBase;
import com.here.xyz.util.service.aws.AwsClientFactoryBase;
import java.io.IOException;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.model.ListMultipartUploadsRequest;
import software.amazon.awssdk.services.s3.model.MultipartUpload;

/**
 * The removal of a conversion step's prefix, against the local S3.
 */
public class RemoveRowFilesTest extends StepTestBase {
  private static final int PART_BYTES = 5 * 1024 * 1024;
  private final S3Client s3 = S3Client.getInstance();
  private final software.amazon.awssdk.services.s3.S3Client sdkClient = AwsClientFactoryBase.s3(Config.instance.AWS_REGION).build();
  private final String conversionPrefix = RowConversionMarkers.stepPrefix(JOB_ID, "s_conversion");
  private final String otherPrefix = RowConversionMarkers.stepPrefix(JOB_ID, "s_other");

  @AfterEach
  public void cleanUp() {
    s3.abortMultipartUploads(JOB_ID + "/");
    cleanS3Files(JOB_ID + "/");
  }

  @Test
  public void removesTheObjectsAndOpenUploadsOfTheConversionStepOnly() throws IOException {
    for (String prefix : List.of(conversionPrefix, otherPrefix)) {
      s3.putObject(RowConversionMarkers.rowFile(prefix, 1), "text/tab-separated-values", "row\n");
      s3.putObject(RowConversionMarkers.manifest(prefix), "application/json", "{}");
      s3.putObject(RowConversionMarkers.plan(prefix), "application/json", "{}");
      s3.putObject(RowConversionMarkers.result(prefix, 0, RowConversionMarkers.RunId.batch(0), 0, true), "application/json", "{}");
      //The upload of a worker that died
      s3.multipartOutputStream(RowConversionMarkers.rowFile(prefix, 2), PART_BYTES, 1).write(new byte[PART_BYTES]);
    }

    step().execute(false);

    assertTrue(s3.listObjects(conversionPrefix).isEmpty(), "The objects of the conversion step must be gone");
    assertTrue(openUploads(conversionPrefix).isEmpty(), "The open uploads of the conversion step must be aborted");
    assertEquals(4, s3.listObjects(otherPrefix).size());
    assertEquals(1, openUploads(otherPrefix).size());
  }

  @Test
  public void failuresAreLoggedAndTheStepSucceeds() {
    RemoveRowFiles step = new RemoveRowFiles() {
      @Override
      protected RowConversionStorage storage() {
        InMemoryRowConversionStorage failing = new InMemoryRowConversionStorage(System::currentTimeMillis);
        failing.fail("deleteFolder", Config.instance.JOBS_S3_BUCKET, conversionPrefix, 1,
            () -> InMemoryRowConversionStorage.s3Error(500));
        failing.fail("abortMultipartUploads", Config.instance.JOBS_S3_BUCKET, conversionPrefix, 1,
            () -> InMemoryRowConversionStorage.s3Error(403));
        return failing;
      }
    }.withConversionStepId("s_conversion");
    step.withJobId(JOB_ID);

    step.execute(false);
  }

  private RemoveRowFiles step() {
    RemoveRowFiles step = new RemoveRowFiles().withConversionStepId("s_conversion");
    step.withJobId(JOB_ID);
    return step;
  }

  private List<String> openUploads(String prefix) {
    return sdkClient.listMultipartUploads(ListMultipartUploadsRequest.builder().bucket(Config.instance.JOBS_S3_BUCKET).prefix(prefix)
        .build()).uploads().stream().map(MultipartUpload::key).toList();
  }
}

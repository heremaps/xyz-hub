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

import com.fasterxml.jackson.annotation.JsonView;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.execution.SyncLambdaStep;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import java.util.List;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Removes the S3 prefix of a {@link ConvertGeoJsonToRows} step after the import has loaded its row files: the row files, the
 * manifest and the working objects, then every multipart upload still open under the prefix, which a worker that died could not
 * abort. A failure is logged and the step still succeeds: the job's deletion removes the objects later, and the lifecycle rule of
 * the jobs bucket the uploads.
 */
public class RemoveRowFiles extends SyncLambdaStep<RemoveRowFiles> {
  private static final Logger logger = LogManager.getLogger();

  @JsonView({Internal.class, Static.class})
  private String conversionStepId;

  public String getConversionStepId() {
    return conversionStepId;
  }

  public void setConversionStepId(String conversionStepId) {
    this.conversionStepId = conversionStepId;
  }

  public RemoveRowFiles withConversionStepId(String conversionStepId) {
    setConversionStepId(conversionStepId);
    return this;
  }

  @Override
  public int getEstimatedExecutionSeconds() {
    return 30;
  }

  @Override
  public String getDescription() {
    return "Removes the row files of the conversion step " + conversionStepId;
  }

  @Override
  public List<Claim> declareClaims() {
    //Only the prefix of the conversion step in the jobs bucket is touched
    return List.of();
  }

  @Override
  public boolean validate() throws ValidationException {
    if (conversionStepId == null || conversionStepId.isBlank())
      throw new ValidationException("The conversion step of the row files to remove is missing.");
    return true;
  }

  @Override
  public void execute(boolean resume) {
    String prefix = RowConversionMarkers.stepPrefix(getJobId(), conversionStepId);
    String bucket = jobsBucket();
    try {
      storage().deleteFolder(bucket, prefix);
      logger.info("[{}] Deleted the objects under {}", getGlobalStepId(), prefix);
    }
    catch (Exception e) {
      logger.warn("[{}] Could not delete the objects under {}; the deletion of the job removes them", getGlobalStepId(), prefix, e);
    }
    try {
      int aborted = storage().abortMultipartUploads(bucket, prefix);
      logger.info("[{}] Aborted {} open multipart uploads under {}", getGlobalStepId(), aborted, prefix);
    }
    catch (Exception e) {
      logger.warn("[{}] Could not abort the open multipart uploads under {}; the lifecycle rule of the bucket removes them",
          getGlobalStepId(), prefix, e);
    }
  }

  protected RowConversionStorage storage() {
    return new S3RowConversionStorage(com.here.xyz.jobs.util.S3Client::getInstance);
  }

  protected String jobsBucket() {
    return Config.instance.JOBS_S3_BUCKET;
  }
}

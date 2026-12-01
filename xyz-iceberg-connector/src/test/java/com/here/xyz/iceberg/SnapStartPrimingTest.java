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

import static org.assertj.core.api.Assertions.assertThat;

import com.here.xyz.iceberg.SnapStartPriming.Result;
import org.junit.jupiter.api.Test;

class SnapStartPrimingTest {

  @Test
  void primingRunsAllStepsWithoutAws() throws Exception {
    int glueRequests = PrimingAws.GLUE_REQUESTS.get(), s3Requests = PrimingAws.S3_REQUESTS.get();
    Result result = SnapStartPriming.prime();
    assertThat(result.failures()).isEmpty();
    assertThat(result.stepMillis()).containsOnlyKeys("table", "events", "aws clients", "gzip", "cleanup");
    //Per round: bbox, tile, radius, search, 2 iterate pages and the gzipped bbox on the whole-file path, bbox, tile and radius on
    //the page-range path
    assertThat(result.features()).isPositive();
    //The reads went through Glue GetTable and S3 GetObject of the local HTTP client
    assertThat(PrimingAws.GLUE_REQUESTS.get()).isGreaterThan(glueRequests);
    assertThat(PrimingAws.S3_REQUESTS.get()).isGreaterThan(s3Requests);
    //Nothing of the priming is left
    assertThat(PrimingAws.TABLES).isEmpty();

    //The hook of the CRaC context runs the priming, too
    new SnapStartPriming().beforeCheckpoint(null);
    assertThat(PrimingAws.TABLES).isEmpty();
  }

  @Test
  void onlySnapStartRegistersThePriming() {
    assertThat(IcebergConnector.snapStart("snap-start")).isTrue();
    assertThat(IcebergConnector.snapStart("on-demand")).isFalse();
    assertThat(IcebergConnector.snapStart("provisioned-concurrency")).isFalse();
    assertThat(IcebergConnector.snapStart(null)).isFalse();
  }
}

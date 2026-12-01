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

import com.here.xyz.connectors.snapstart.ConnectorPriming.Result;
import com.here.xyz.connectors.snapstart.SnapStartPriming;
import java.util.List;
import org.junit.jupiter.api.Test;

class IcebergPrimingTest {

  @Test
  void primingRunsAllStepsWithoutAws() {
    int glueRequests = PrimingAws.GLUE_REQUESTS.get(), s3Requests = PrimingAws.S3_REQUESTS.get();
    Result result = new IcebergPriming().run();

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
  }

  @Test
  void theSnapStartHookRunsTheIcebergPriming() {
    int glueRequests = PrimingAws.GLUE_REQUESTS.get();
    //The CRaC hook of the Lambda jar finds the priming of this module and no other one
    new SnapStartPriming().beforeCheckpoint(null);
    List<Result> results = SnapStartPriming.primeAll();

    assertThat(results).extracting(Result::name).containsExactly("iceberg");
    assertThat(results.get(0).failures()).isEmpty();
    assertThat(PrimingAws.GLUE_REQUESTS.get()).isGreaterThan(glueRequests);
    assertThat(PrimingAws.TABLES).isEmpty();
  }
}

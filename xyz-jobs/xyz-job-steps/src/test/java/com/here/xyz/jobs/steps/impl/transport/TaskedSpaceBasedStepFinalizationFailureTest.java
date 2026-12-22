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

package com.here.xyz.jobs.steps.impl.transport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.impl.StubHttpResponse;
import com.here.xyz.models.hub.Space;
import com.here.xyz.util.web.HubWebClient;
import com.here.xyz.util.web.XyzWebClient.WebClientException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * A tasked step whose success handling fails, here because the Hub does not answer while the space is loaded to collect the task
 * outputs, fails as retryable exactly if the error is transient.
 */
class TaskedSpaceBasedStepFinalizationFailureTest {

  @BeforeAll
  static void initConfig() {
    if (Config.instance == null)
      new Config();
  }

  @ParameterizedTest
  @CsvSource({"503, true", "400, false"})
  void failureOfTheSuccessHandlingKeepsItsRetryableFlag(int hubStatus, boolean expectedRetryable) {
    FinalizingImportStep step = new FinalizingImportStep(hubStatus);
    //In a simulation, the failure report throws instead of reporting to the job service and SFN
    assertThrows(RuntimeException.class, step::runSuccessHandling);
    assertEquals(expectedRetryable, step.getStatus().isFailedRetryable());
  }

  private static class FinalizingImportStep extends TaskedImportFilesToSpace {
    private final HubWebClient hubWebClient;

    FinalizingImportStep(int hubStatus) {
      isSimulation = true;
      withSpaceId("someSpace");
      hubWebClient = new HubWebClient("http://localhost") {
        @Override
        public Space loadSpace(String spaceId, boolean skipLocalCache) throws WebClientException {
          throw StubHttpResponse.errorResponse(hubStatus);
        }
      };
    }

    @Override
    protected HubWebClient hubWebClient() {
      return hubWebClient;
    }

    void runSuccessHandling() {
      reportAsyncSuccess();
    }
  }
}

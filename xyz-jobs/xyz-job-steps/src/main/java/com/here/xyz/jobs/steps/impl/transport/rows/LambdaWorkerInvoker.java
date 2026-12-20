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

import static com.here.xyz.jobs.util.AwsClientFactory.lambdaClient;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.lambda.model.InvocationType;
import software.amazon.awssdk.services.lambda.model.InvokeRequest;
import software.amazon.awssdk.services.lambda.model.InvokeResponse;

/**
 * Invokes the worker function asynchronously ({@code InvocationType=Event}): Lambda queues the event and returns.
 */
public class LambdaWorkerInvoker implements WorkerInvoker {
  @Override
  public void invoke(String functionArn, byte[] payload) {
    InvokeResponse response = lambdaClient().invoke(InvokeRequest.builder()
        .functionName(functionArn)
        .invocationType(InvocationType.EVENT)
        .payload(SdkBytes.fromByteArray(payload))
        .build());
    if (response.statusCode() / 100 != 2)
      throw new IllegalStateException("The invocation of " + functionArn + " was answered with status " + response.statusCode());
  }
}

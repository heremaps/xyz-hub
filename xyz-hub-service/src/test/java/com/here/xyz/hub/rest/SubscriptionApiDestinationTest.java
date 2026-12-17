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

package com.here.xyz.hub.rest;

import static io.netty.handler.codec.http.HttpResponseStatus.BAD_REQUEST;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.here.xyz.util.service.HttpException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class SubscriptionApiDestinationTest {

  @ParameterizedTest
  @ValueSource(strings = {
      "some-destination",
      "job:some-job",
      "sqs:arn:aws:sqs:eu-west-1:123456789012:my-queue",
      "sqs:arn:aws:sqs:us-east-1:123456789012:my_queue.fifo",
      "sqs:arn:aws-cn:sqs:cn-north-1:123456789012:my-queue",
      "sqs:arn:aws-us-gov:sqs:us-gov-west-1:123456789012:my-queue",
      "https://example.com/notifications",
      "HTTPS://example.com:8443/notifications?key=value",
      "http://example.com"
  })
  public void validDestinations(String destination) {
    assertDoesNotThrow(() -> SubscriptionApi.validateDestinationFormat(destination));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "sqs:",
      "sqs:my-queue",
      "sqs:https://sqs.eu-west-1.amazonaws.com/123456789012/my-queue",
      "sqs:arn:aws:sns:eu-west-1:123456789012:my-topic",
      "sqs:arn:aws:sqs:eu-west-1:1234:my-queue",
      "sqs:arn:aws:sqs::123456789012:my-queue",
      "sqs:arn:aws:sqs:eu-west-1:123456789012:my queue",
      "sqs:arn:aws:sqs:eu-west-1:123456789012:my.queue",
      "sqs:arn:aws:sqs:eu-west-1:123456789012:a12345678901234567890123456789012345678901234567890123456789012345678901234567890",
      "sqs:arn:aws:sqs:eu-west-1:123456789012:a123456789012345678901234567890123456789012345678901234567890123456789012345.fifo",
      "https://",
      "https:///notifications",
      "https://user:password@example.com/notifications",
      "https://example.com/notifications#fragment",
      "https://exa mple.com/notifications"
  })
  public void invalidDestinations(String destination) {
    HttpException e = assertThrows(HttpException.class, () -> SubscriptionApi.validateDestinationFormat(destination));
    assertEquals(BAD_REQUEST, e.status);
  }
}

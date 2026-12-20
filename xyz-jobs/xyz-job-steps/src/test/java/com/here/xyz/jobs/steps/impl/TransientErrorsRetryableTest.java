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

package com.here.xyz.jobs.steps.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.resources.TooManyResourcesClaimed;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper.HeadLayout;
import com.here.xyz.util.web.XyzWebClient.WebClientException;
import java.io.IOException;
import java.sql.SQLException;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import software.amazon.awssdk.core.exception.SdkException;

/**
 * The classification of the errors of the steps after a load into a detached hashed head: a transient error keeps the job
 * resumable, every other error passes unchanged.
 */
class TransientErrorsRetryableTest {
  private static final String WHAT = "Loading the head";

  @BeforeAll
  static void initConfig() {
    if (Config.instance == null)
      new Config();
  }

  static Stream<Arguments> transientErrors() {
    return Stream.of(
        Arguments.of(new SQLException("connection lost", "08006")),
        Arguments.of(new IOException("read failed")),
        Arguments.of(SdkException.builder().message("throttled").build()),
        Arguments.of(new WebClientException("timeout")),
        Arguments.of(StubHttpResponse.errorResponse(503)));
  }

  static Stream<Arguments> errorsThatPassUnchanged() {
    return Stream.of(
        Arguments.of(new SQLException("no task table", "42P01")),
        Arguments.of(StubHttpResponse.errorResponse(400)),
        Arguments.of(new StepException("content error").withRetryable(false)),
        Arguments.of(new IllegalStateException("bug")),
        Arguments.of(new TooManyResourcesClaimed("too many")));
  }

  @ParameterizedTest
  @MethodSource("transientErrors")
  void aTransientErrorBecomesRetryable(Exception error) {
    StepException mapped = new ClassifyingStep().classify(error);
    assertNotNull(mapped);
    assertTrue(mapped.isRetryable());
    assertTrue(mapped.getMessage().startsWith(WHAT + ": "), mapped.getMessage());
    assertSame(error, mapped.getCause());
  }

  @Test
  void aRetryableHubErrorKeepsItsCode() {
    assertEquals("HTTP-503", new ClassifyingStep().classify(StubHttpResponse.errorResponse(503)).getCode());
  }

  @ParameterizedTest
  @MethodSource("errorsThatPassUnchanged")
  void anyOtherErrorPassesUnchanged(Exception error) {
    assertNull(new ClassifyingStep().classify(error));
  }

  @Test
  void loadingTheHeadLayoutFailsRetryableOnATransientError() {
    ClassifyingStep step = new ClassifyingStep();
    step.headLayoutFailure = new SQLException("connection lost", "08006");
    StepException e = assertThrows(StepException.class, step::loadHeadLayout);
    assertTrue(e.isRetryable());
    step.headLayoutFailure = new SQLException("no task table", "42P01");
    assertEquals("42P01", assertThrows(SQLException.class, step::loadHeadLayout).getSQLState());
  }

  @Test
  void onlyAPartitionedHeadThatIsNotAttachedIsADetachedHashedHead() {
    assertTrue(SpaceBasedStep.isDetachedHashedHead(new HeadLayout(true, true, false, 16, List.of())));
    assertFalse(SpaceBasedStep.isDetachedHashedHead(new HeadLayout(true, true, true, 16, List.of())));
    assertFalse(SpaceBasedStep.isDetachedHashedHead(new HeadLayout(true, false, false, 0, List.of())));
    assertFalse(SpaceBasedStep.isDetachedHashedHead(new HeadLayout(false, false, false, 0, List.of())));
    assertFalse(SpaceBasedStep.isDetachedHashedHead(null));
  }

  private static class ClassifyingStep extends DropIndexes {
    private Exception headLayoutFailure;

    StepException classify(Exception e) {
      return toRetryableIfTransient(WHAT, e);
    }

    @Override
    protected HeadLayout readHeadLayout() throws SQLException {
      if (headLayoutFailure instanceof SQLException sqlException)
        throw sqlException;
      return new HeadLayout(false, false, false, 0, List.of());
    }
  }
}

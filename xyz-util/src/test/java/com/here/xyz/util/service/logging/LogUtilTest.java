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
package com.here.xyz.util.service.logging;

import static com.here.xyz.util.service.logging.LogUtil.MAX_STREAM_ID_LENGTH;
import static com.here.xyz.util.service.logging.LogUtil.appendHeaders;
import static com.here.xyz.util.service.logging.LogUtil.sanitizeStreamId;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.MultiMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class LogUtilTest {

  @ParameterizedTest
  @ValueSource(strings = {
      "J5mTbtId6y",
      "f93b642c-3cb8-481b-affa-0e12cf2ecdba-J5mTbtId6y",
      "PREP-f93b642c-3cb8-481b-affa-0e12cf2ecdba",
      "MUSafdb-604d-e8418c2d-46e7-4412-b11b-90c6703e85c8-cg0of3-CGW9685-CPOSM29ac-osmconf-attempt(0of3)",
      "iml-2336d6ff|59065121|0|[3112301312]-cC6OXYrNyV",
      "iml-2336d6ff|2e8d7bee|0|TileId=31123013200 | Layer=topology | SparkInfo=stage 48 (TID 27)-vk8D1zA3kz",
      "jobId.stepId"
  })
  public void validStreamIdsAreKept(String streamId) {
    assertEquals(streamId, sanitizeStreamId(streamId));
  }

  @Test
  public void disallowedCharactersAreReplaced() {
    assertEquals("abc__-x", sanitizeStreamId("abc/*-x"));
    assertEquals("abc__", sanitizeStreamId("abc*/"));
    assertEquals("a_b_c_d_e_f", sanitizeStreamId("a'b\"c;d\\e\nf"));
    assertEquals("___", sanitizeStreamId("ä{}"));
  }

  @Test
  public void longStreamIdIsCut() {
    assertEquals(MAX_STREAM_ID_LENGTH, sanitizeStreamId("A".repeat(MAX_STREAM_ID_LENGTH + 100)).length());
  }

  @Test
  public void emptyStreamIdIsNull() {
    assertNull(sanitizeStreamId(null));
    assertNull(sanitizeStreamId(""));
  }

  @Test
  public void headersAreAppended() {
    StringBuilder buf = new StringBuilder();
    appendHeaders(MultiMap.caseInsensitiveMultiMap().add("Stream-Id", "abc").add("X-Forwarded-For", "1.2.3.4"), buf, null, () -> null);
    assertEquals("Stream-Id : abc\n", buf.toString());
  }

  @Test
  public void headersThatFailWhileIteratedDoNotFailTheLogEntry() {
    //Like Vert.x' HeadersMultiMap if the headers are changed while they are iterated
    Iterable<Entry<String, String>> failingHeaders = () -> new Iterator<>() {
      private boolean first = true;

      @Override
      public boolean hasNext() {
        return true;
      }

      @Override
      public Entry<String, String> next() {
        if (first) {
          first = false;
          return Map.entry("Stream-Id", "abc");
        }
        throw new NullPointerException("Cannot read field \"key\" because \"this.val$next\" is null");
      }
    };

    StringBuilder buf = new StringBuilder();
    appendHeaders(failingHeaders, buf, null, () -> null);
    assertTrue(buf.toString().startsWith("Stream-Id : abc\n(Headers could not be read: java.lang.NullPointerException"), buf.toString());
  }
}

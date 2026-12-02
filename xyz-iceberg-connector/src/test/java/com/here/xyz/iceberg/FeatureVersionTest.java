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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Arrays;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class FeatureVersionTest {

  private static final Logger logger = LogManager.getLogger(FeatureVersionTest.class);

  @Test
  void replacesTheVersionInTheSpacingOfJsonb() {
    assertThat(FeatureVersion.zeroed("{\"id\": \"a\", \"type\": \"Feature\", \"properties\": {\"name\": \"x\", "
        + "\"@ns:com:here:xyz\": {\"version\": 5, \"createdAt\": 1}}}"))
        .isEqualTo("{\"id\": \"a\", \"type\": \"Feature\", \"properties\": {\"name\": \"x\", "
            + "\"@ns:com:here:xyz\": {\"version\": 0, \"createdAt\": 1}}}");
  }

  @Test
  void replacesTheVersionInCompactJson() {
    assertThat(FeatureVersion.zeroed("{\"type\":\"Feature\",\"properties\":{\"@ns:com:here:xyz\":{\"createdAt\":1,"
        + "\"version\":12345,\"updatedAt\":2}},\"id\":\"a\"}"))
        .isEqualTo("{\"type\":\"Feature\",\"properties\":{\"@ns:com:here:xyz\":{\"createdAt\":1,\"version\":0,\"updatedAt\":2}},"
            + "\"id\":\"a\"}");
  }

  @Test
  void replacesOnlyTheVersionOfTheXyzNamespaceOfTheProperties() {
    String before = "{\"version\":9,\"geometry\":{\"type\":\"Point\",\"coordinates\":[1,2],\"version\":7},\"@ns:com:here:xyz\":"
        + "{\"version\":1},\"properties\":{\"version\":8,\"x\":{\"@ns:com:here:xyz\":{\"version\":6}},"
        + "\"s\":\"\\\"@ns:com:here:xyz\\\":{\\\"version\\\":4}\",\"list\":[{\"version\":2}],\"@ns:com:here:xyz\":{\"version\":";
    String after = "},\"after\":{\"version\":5}},\"tail\":[\"version\"]}";
    assertThat(FeatureVersion.zeroed(before + "3" + after)).isEqualTo(before + "0" + after);
  }

  @Test
  void insertsTheVersionIfTheXyzNamespaceHasNone() {
    assertThat(FeatureVersion.zeroed("{\"properties\":{\"@ns:com:here:xyz\":{\"createdAt\":1}},\"id\":\"a\"}"))
        .isEqualTo("{\"properties\":{\"@ns:com:here:xyz\":{\"version\": 0, \"createdAt\":1}},\"id\":\"a\"}");
  }

  @Test
  void insertsTheVersionIntoAnEmptyXyzNamespace() {
    assertThat(FeatureVersion.zeroed("{\"properties\": {\"@ns:com:here:xyz\": {}}}"))
        .isEqualTo("{\"properties\": {\"@ns:com:here:xyz\": {\"version\": 0}}}");
  }

  /**
   * As jsonb_set, which does not create the intermediate keys
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "{\"type\":\"Feature\",\"id\":\"a\"}",
      "{\"properties\":null}",
      "{\"properties\":[{\"@ns:com:here:xyz\":{\"version\":1}}]}",
      "{\"properties\":{\"name\":\"a\"}}",
      "{\"properties\":{\"@ns:com:here:xyz\":\"version\"}}",
      "{\"@ns:com:here:xyz\":{\"version\":1},\"geometry\":{\"properties\":{\"@ns:com:here:xyz\":{\"version\":1}}}}",
      "[{\"properties\":{\"@ns:com:here:xyz\":{\"version\":1}}}]",
      "\"properties\""})
  void leavesAFeatureWithoutTheXyzNamespaceUnchanged(String json) {
    assertThat(FeatureVersion.zeroed(json)).isSameAs(json);
  }

  @ParameterizedTest
  @ValueSource(strings = {"\"5\"", "{\"major\":{\"minor\":[1,2]}}", "[1,[2]]", "null", "true", "-1.5e3", "\"a \\\" } b\""})
  void replacesAVersionOfAnyType(String version) {
    String before = "{\"properties\":{\"@ns:com:here:xyz\":{\"version\":", after = ",\"author\":\"a\"},\"name\":\"n\"}}";
    assertThat(FeatureVersion.zeroed(before + version + after)).isEqualTo(before + "0" + after);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "{\"properties\":{\"@ns:com:here:xyz\":{\"version\":",
      "{\"properties\":{\"@ns:com:here:xyz\" 1}}",
      "{\"properties\":{\"@ns:com:here:xyz\":{\"version\":tru}}}",
      "{\"geometry\":{\"type\":,\"properties\":{\"@ns:com:here:xyz\":{\"version\":1}}}",
      "{\"properties\":{\"@ns:com:here:xyz\":{\"createdAt\":1"})
  void failsOnMalformedJson(String json) {
    assertThatThrownBy(() -> FeatureVersion.zeroed(json)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Malformed feature JSON");
  }

  /**
   * The offsets are character offsets of the string: characters outside the ASCII range (one with a surrogate pair) before the
   * version do not shift the replaced span
   */
  @Test
  void replacesTheVersionAfterNonAsciiCharacters() {
    String before = "{\"properties\":{\"name\":\"Straße 😀\",\"@ns:com:here:xyz\":{\"version\":", after = "}},\"x\":\"€\"}";
    assertThat(FeatureVersion.zeroed(before + "42" + after)).isEqualTo(before + "0" + after);
  }

  /**
   * Logs the median time of patching a large feature, whose geometry comes before its properties. The bound only catches a
   * pathological slowdown, the cost of the patch per read is measured on the reads of a deployment.
   */
  @Test
  void patchesALargeFeatureQuickly() {
    StringBuilder json = new StringBuilder("{\"type\":\"Feature\",\"id\":\"big\",\"geometry\":{\"type\":\"Polygon\",\"coordinates\":[[");
    for (int i = 0; json.length() < 1_000_000; i++)
      json.append(i == 0 ? "" : ",").append('[').append(13.123456789 + i * 1e-7).append(',').append(52.123456789 + i * 1e-7)
          .append(']');
    json.append("]]},\"properties\":{\"name\":\"big\",\"@ns:com:here:xyz\":{\"version\":17,\"createdAt\":1}}}");
    String feature = json.toString();
    String expected = feature.replace("\"version\":17", "\"version\":0");
    for (int i = 0; i < 5; i++)
      assertThat(FeatureVersion.zeroed(feature)).isEqualTo(expected);

    long[] nanos = new long[20];
    for (int i = 0; i < nanos.length; i++) {
      long start = System.nanoTime();
      String patched = FeatureVersion.zeroed(feature);
      nanos[i] = System.nanoTime() - start;
      assertThat(patched).hasSameSizeAs(expected);
    }
    Arrays.sort(nanos);
    double medianMs = (nanos[nanos.length / 2 - 1] + nanos[nanos.length / 2]) / 2 / 1e6;
    logger.info("Median time of patching a feature of {} characters: {} ms", feature.length(), String.format("%.3f", medianMs));
    assertThat(medianMs).isLessThan(50);
  }
}

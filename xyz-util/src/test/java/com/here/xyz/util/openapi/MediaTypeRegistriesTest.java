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

package com.here.xyz.util.openapi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class MediaTypeRegistriesTest {

  private static final List<String> VERTX4_TYPES = List.of("application/json", "application/json; charset=utf-8",
      "multipart/form-data", "application/hal+json");

  @ParameterizedTest
  @ValueSource(strings = {
      "application/json",
      "application/json; charset=utf-8",
      "multipart/form-data",
      "application/hal+json",
      "application/vnd.here.changeset-collection",
      "application/vnd.here.changeset",
      "application/vnd.here.compact-changeset",
      "application/geo+json",
      "application/vnd.mapbox-vector-tile",
      "application/vnd.here.feature-modification-list",
      "application/vnd.here.map-changeset",
      "application/x-empty",
      "text/plain",
      "APPLICATION/GEO+JSON"
  })
  void hubAccepts(String mediaType) {
    assertTrue(MediaTypeRegistries.hub().isSupported(mediaType));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "application/geo+json-seq",
      "application/octet-stream",
      "application/x-www-form-urlencoded",
      "application/vnd.foo+json",
      "text/plain; charset=utf-8"
  })
  void hubRejects(String mediaType) {
    assertFalse(MediaTypeRegistries.hub().isSupported(mediaType));
  }

  @ParameterizedTest
  @ValueSource(strings = {"application/json", "application/json; charset=utf-8", "multipart/form-data", "application/hal+json",
      "APPLICATION/JSON"})
  void vertx4DefaultAccepts(String mediaType) {
    assertTrue(MediaTypeRegistries.vertx4Default().isSupported(mediaType));
  }

  @ParameterizedTest
  @ValueSource(strings = {"application/geo+json", "text/plain", "application/vnd.foo+json", "application/json;charset=utf-8"})
  void vertx4DefaultRejects(String mediaType) {
    assertFalse(MediaTypeRegistries.vertx4Default().isSupported(mediaType));
  }

  @Test
  void supportedTypesKeepTheVertx4Order() {
    assertEquals(VERTX4_TYPES, MediaTypeRegistries.vertx4Default().supportedTypes());
    assertEquals(VERTX4_TYPES, MediaTypeRegistries.hub().supportedTypes().subList(0, 4));
    assertEquals(13, MediaTypeRegistries.hub().supportedTypes().size());
  }
}

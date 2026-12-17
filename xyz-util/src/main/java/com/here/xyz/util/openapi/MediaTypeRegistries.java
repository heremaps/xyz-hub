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

import io.vertx.core.buffer.Buffer;
import io.vertx.openapi.mediatype.ContentAnalyser;
import io.vertx.openapi.mediatype.ContentAnalyserFactory;
import io.vertx.openapi.mediatype.MediaTypeRegistration;
import io.vertx.openapi.mediatype.MediaTypeRegistry;
import io.vertx.openapi.validation.ValidationContext;
import java.util.List;

/**
 * Media type registries for OpenAPI contracts that accept exactly the media types of Vert.x 4.5.
 * <p>
 * The lists and the matching are the ones of Vert.x 4.5: a media type of a contract is supported if its raw string (including
 * any parameters such as {@code ; charset=utf-8}) in lower case is one of the listed types.
 * <ul>
 *   <li>{@link #vertx4Default()}: the list of Vert.x 4.5 ({@code io.vertx.openapi.contract.MediaType.SUPPORTED_MEDIA_TYPES})</li>
 *   <li>{@link #hub()}: the Vert.x 4.5 list plus the media types used by the XYZ Hub contract (formerly added by the Hub's shadow
 *   of {@code io.vertx.openapi.contract.MediaType}). Contracts of services built on the Hub can use it as well.</li>
 * </ul>
 * Pass a registry to {@code OpenAPIContract.builder(vertx).mediaTypeRegistry(...)}.
 */
public class MediaTypeRegistries {

  private static final String APPLICATION_JSON = "application/json";
  private static final String APPLICATION_JSON_UTF8 = APPLICATION_JSON + "; charset=utf-8";
  private static final String MULTIPART_FORM_DATA = "multipart/form-data";
  private static final String APPLICATION_HAL_JSON = "application/hal+json";

  private static final List<String> HUB_TYPES = List.of(
      "application/vnd.here.changeset-collection",
      "application/vnd.here.changeset",
      "application/vnd.here.compact-changeset",
      "application/geo+json",
      "application/vnd.mapbox-vector-tile",
      "application/vnd.here.feature-modification-list",
      "application/vnd.here.map-changeset",
      "application/x-empty",
      "text/plain");

  private MediaTypeRegistries() {}

  /**
   * @return a registry with exactly the media types Vert.x 4.5 supported: application/json, "application/json; charset=utf-8",
   * multipart/form-data and application/hal+json
   */
  public static MediaTypeRegistry vertx4Default() {
    return MediaTypeRegistry.createEmpty()
        .register(new ExactTypes(List.of(APPLICATION_JSON, APPLICATION_JSON_UTF8), ContentAnalyserFactory.json()))
        .register(new ExactTypes(List.of(MULTIPART_FORM_DATA), ContentAnalyserFactory.multipart()))
        .register(new ExactTypes(List.of(APPLICATION_HAL_JSON), ContentAnalyserFactory.json()));
  }

  /**
   * @return a registry with the media types of {@link #vertx4Default()} plus the ones of the XYZ Hub contract
   * (application/geo+json, application/vnd.here.feature-modification-list, ...)
   */
  public static MediaTypeRegistry hub() {
    //The Hub's own types are never validated (request validation is off on all routes), so they get no content analysis
    return vertx4Default().register(new ExactTypes(HUB_TYPES, ContentAnalyserFactory.noop()));
  }

  /**
   * Matches the raw media type string in lower case against a fixed list, as Vert.x 4.5 did.
   */
  private static class ExactTypes implements MediaTypeRegistration {

    private final List<String> types;
    private final ContentAnalyserFactory analyserFactory;

    private ExactTypes(List<String> types, ContentAnalyserFactory analyserFactory) {
      this.types = types;
      this.analyserFactory = analyserFactory;
    }

    @Override
    public ContentAnalyser createContentAnalyser(String contentType, Buffer content, ValidationContext context) {
      return analyserFactory.create(contentType, content, context);
    }

    @Override
    public boolean canHandle(String mediaType) {
      return types.contains(mediaType.toLowerCase());
    }

    @Override
    public List<String> supportedTypes() {
      return types;
    }
  }
}

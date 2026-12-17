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

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonLocation;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * Sets the version of a stored feature JSON to 0, as the Hub's Postgres reads of a composite space do for the features it inherits
 * ({@code jsonb_set(jsondata, '{properties, @ns:com:here:xyz, version}', 0)}), on the string: everything but the replaced or inserted
 * characters stays as it is.
 */
final class FeatureVersion {

  private static final JsonFactory FACTORY = new JsonFactory();
  private static final String PROPERTIES = "properties";
  private static final String XYZ_NAMESPACE = "@ns:com:here:xyz";
  private static final String VERSION = "version";

  private FeatureVersion() {}

  /**
   * The feature JSON with the value of {@code properties.@ns:com:here:xyz.version} replaced by {@code 0}, whatever its type. If
   * {@code @ns:com:here:xyz} has no {@code version}, {@code "version": 0} is inserted as its first key. If the feature has no object
   * {@code properties} or no object {@code @ns:com:here:xyz} in it, as {@code jsonb_set}, it returns the feature JSON unchanged:
   * the same instance.
   * <p>
   * The parser reads the JSON only up to the version; it skips all other values. Its character offsets are indexes into the string,
   * because a parser of a String reads characters.
   *
   * @throws IllegalArgumentException if the JSON up to the version is malformed
   */
  static String zeroed(String featureJson) {
    try (JsonParser parser = FACTORY.createParser(featureJson)) {
      if (parser.nextToken() != JsonToken.START_OBJECT || !toField(parser, PROPERTIES) || parser.nextToken() != JsonToken.START_OBJECT
          || !toField(parser, XYZ_NAMESPACE) || parser.nextToken() != JsonToken.START_OBJECT)
        return featureJson;
      int objectStart = offset(parser.currentTokenLocation());
      boolean empty = true;
      for (JsonToken token = parser.nextToken(); token == JsonToken.FIELD_NAME; token = parser.nextToken()) {
        if (VERSION.equals(parser.currentName())) {
          JsonToken value = parser.nextToken();
          int start = offset(parser.currentTokenLocation());
          if (value.isStructStart())
            parser.skipChildren();
          else
            parser.finishToken();
          int end = offset(parser.currentLocation());
          return featureJson.substring(0, start) + "0" + featureJson.substring(end);
        }
        empty = false;
        parser.nextToken();
        parser.skipChildren();
      }
      return featureJson.substring(0, objectStart + 1) + (empty ? "\"version\": 0" : "\"version\": 0, ")
          + featureJson.substring(objectStart + 1);
    }
    catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Malformed feature JSON: " + e.getOriginalMessage(), e);
    }
    catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Moves the parser from the start of an object to the name of its field, or to the end of the object.
   *
   * @return true if the object has the field
   */
  private static boolean toField(JsonParser parser, String name) throws IOException {
    for (JsonToken token = parser.nextToken(); token == JsonToken.FIELD_NAME; token = parser.nextToken()) {
      if (name.equals(parser.currentName()))
        return true;
      parser.nextToken();
      parser.skipChildren();
    }
    return false;
  }

  private static int offset(JsonLocation location) {
    long offset = location.getCharOffset();
    if (offset < 0 || offset > Integer.MAX_VALUE)
      throw new IllegalStateException("No character offset of the feature JSON");
    return (int) offset;
  }
}

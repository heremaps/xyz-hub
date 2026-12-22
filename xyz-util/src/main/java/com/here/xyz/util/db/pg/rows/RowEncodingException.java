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

package com.here.xyz.util.db.pg.rows;

/**
 * An input line breaks a rule of the row format: a content error. The message names the rule and, where it helps, the position
 * in the line or the structural reason. It never contains feature content, so it can be logged in every region.
 */
public class RowEncodingException extends Exception {
  private final Rule rule;

  public RowEncodingException(Rule rule, String detail) {
    super(rule.description + (detail == null ? "" : " (" + detail + ")"));
    this.rule = rule;
  }

  public Rule getRule() {
    return rule;
  }

  /**
   * The rules of the row format whose violation fails the conversion. The section is the one of the contract of the row format
   * version 1, for the reader of an error message.
   */
  public enum Rule {
    INVALID_UTF8("5.1", "the line is not valid UTF-8"),
    INVALID_JSON("5.1", "the line is not valid JSON"),
    NOT_AN_OBJECT("5.1", "the line is not a JSON object"),
    NUL_CHARACTER("5.1", "a string holds the character U+0000"),
    LONE_SURROGATE("5.1", "a string holds a UTF-16 surrogate without its pair"),
    LINE_TOO_LONG("4.1", "the line is longer than " + RowEncoder.MAX_LINE_BYTES + " bytes"),
    GZIP_BYTES("3.5", "the input starts with the gzip bytes 1f 8b, but has neither the suffix .gz nor Content-Encoding gzip"),
    INVALID_FEATURE_COLLECTION("5.1", "the line has no array features of JSON objects"),
    INVALID_DELETED("5.2", "properties.@ns:com:here:xyz.deleted is not a boolean value"),
    INVALID_TIMESTAMP("5.7", "a retained createdAt or updatedAt is a string that is not JSON text"),
    INVALID_GEOMETRY("5.8", "the geometry is not valid GeoJSON"),
    UNSUPPORTED_CRS("5.8", "an invalid geometry has a crs other than EPSG:4326"),
    INVALID_COORDINATE("5.8", "a coordinate is neither a number nor a string with a JSON number");

    public final String section;
    public final String description;

    Rule(String section, String description) {
      this.section = section;
      this.description = description;
    }
  }
}

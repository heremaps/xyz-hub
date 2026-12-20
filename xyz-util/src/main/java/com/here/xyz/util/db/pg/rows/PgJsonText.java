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

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map.Entry;

/**
 * The text PostgreSQL gives for a JSONB value, as {@code jsondata->>'id'} and {@code (... ->> ...)::BOOLEAN} of the import
 * trigger see it.
 */
final class PgJsonText {
  private PgJsonText() {}

  /**
   * @return The text of {@code ->>} for the value: the content of a string, otherwise the canonical JSONB text output
   */
  static String text(JsonNode value) {
    if (value.isTextual())
      return value.textValue();
    StringBuilder sb = new StringBuilder();
    append(sb, value);
    return sb.toString();
  }

  /**
   * The text output of PostgreSQL's numeric type for a JSON number: no exponent, the scale of the input.
   */
  static String number(JsonNode number) {
    if (number.isBigDecimal())
      return number.decimalValue().toPlainString();
    return number.bigIntegerValue().toString();
  }

  /**
   * PostgreSQL's boolean input ({@code boolin}): blanks around the value are ignored; true for a prefix of {@code true} or
   * {@code yes}, for {@code on} and {@code 1}; false for a prefix of {@code false} or {@code no}, for {@code of}, {@code off}
   * and {@code 0}; any case.
   *
   * @return The value, or null if PostgreSQL rejects the text
   */
  static Boolean parseBoolean(String text) {
    int start = 0;
    int end = text.length();
    while (start < end && isSpace(text.charAt(start)))
      start++;
    while (end > start && isSpace(text.charAt(end - 1)))
      end--;
    if (start == end)
      return null;
    String value = asciiLowerCase(text.substring(start, end));
    return switch (value.charAt(0)) {
      case 't' -> "true".startsWith(value) ? true : null;
      case 'f' -> "false".startsWith(value) ? false : null;
      case 'y' -> "yes".startsWith(value) ? true : null;
      case 'n' -> "no".startsWith(value) ? false : null;
      case 'o' -> value.equals("on") ? Boolean.TRUE : value.equals("of") || value.equals("off") ? Boolean.FALSE : null;
      case '1' -> value.length() == 1 ? true : null;
      case '0' -> value.length() == 1 ? false : null;
      default -> null;
    };
  }

  private static boolean isSpace(char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\u000b' || c == '\f';
  }

  private static String asciiLowerCase(String s) {
    char[] chars = s.toCharArray();
    for (int i = 0; i < chars.length; i++)
      if (chars[i] >= 'A' && chars[i] <= 'Z')
        chars[i] += 'a' - 'A';
    return new String(chars);
  }

  private static void append(StringBuilder sb, JsonNode value) {
    switch (value.getNodeType()) {
      case STRING -> appendString(sb, value.textValue());
      case NUMBER -> sb.append(number(value));
      case BOOLEAN -> sb.append(value.booleanValue());
      case NULL -> sb.append("null");
      case ARRAY -> {
        sb.append('[');
        Iterator<JsonNode> elements = value.elements();
        for (int i = 0; elements.hasNext(); i++) {
          if (i > 0)
            sb.append(", ");
          append(sb, elements.next());
        }
        sb.append(']');
      }
      case OBJECT -> {
        //JSONB stores the keys ordered by their length in bytes first, then bytewise
        List<Entry<String, JsonNode>> fields = new ArrayList<>();
        value.fields().forEachRemaining(fields::add);
        fields.sort((a, b) -> compareKeys(a.getKey(), b.getKey()));
        sb.append('{');
        for (int i = 0; i < fields.size(); i++) {
          if (i > 0)
            sb.append(", ");
          appendString(sb, fields.get(i).getKey());
          sb.append(": ");
          append(sb, fields.get(i).getValue());
        }
        sb.append('}');
      }
      default -> throw new IllegalArgumentException("Unexpected JSON node " + value.getNodeType());
    }
  }

  private static int compareKeys(String a, String b) {
    byte[] x = a.getBytes(UTF_8);
    byte[] y = b.getBytes(UTF_8);
    if (x.length != y.length)
      return Integer.compare(x.length, y.length);
    for (int i = 0; i < x.length; i++)
      if (x[i] != y[i])
        return Integer.compare(x[i] & 0xFF, y[i] & 0xFF);
    return 0;
  }

  //escape_json of PostgreSQL
  private static void appendString(StringBuilder sb, String s) {
    sb.append('"');
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      switch (c) {
        case '\b' -> sb.append("\\b");
        case '\f' -> sb.append("\\f");
        case '\n' -> sb.append("\\n");
        case '\r' -> sb.append("\\r");
        case '\t' -> sb.append("\\t");
        case '"' -> sb.append("\\\"");
        case '\\' -> sb.append("\\\\");
        default -> {
          if (c < ' ')
            sb.append(String.format("\\u%04x", (int) c));
          else
            sb.append(c);
        }
      }
    }
    sb.append('"');
  }
}

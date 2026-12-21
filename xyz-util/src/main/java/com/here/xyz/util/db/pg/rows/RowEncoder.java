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

import static com.here.xyz.util.db.pg.rows.EncodeSettings.EntityPerLine.FeatureCollection;
import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.INVALID_DELETED;
import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.INVALID_FEATURE_COLLECTION;
import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.INVALID_JSON;
import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.INVALID_TIMESTAMP;
import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.INVALID_UTF8;
import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.UNSUPPORTED_CRS;
import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.LINE_TOO_LONG;
import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.LONE_SURROGATE;
import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.NOT_AN_OBJECT;
import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.NUL_CHARACTER;
import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonLocation;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamWriteConstraints;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.math.BigInteger;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;

/**
 * Turns GeoJSON lines into the rows of the row format version 1: PostgreSQL {@code COPY} text with the columns {@code id},
 * {@code jsondata}, {@code geo} (hex EWKB or {@code \N}) and {@code i}, each row ending with {@code \n}. The rows are the ones today's
 * import trigger for empty layers ({@code tasked_import_from_s3_trigger_for_empty_layer} and {@code import_from_s3_enrich_feature} of
 * {@code transport.sql}, {@code xyz_reduce_precision} of {@code ext.sql}) writes for the same features, with these differences:
 * <ul>
 *   <li>{@code createdAt} and {@code updatedAt}, where they are not retained, are {@link EncodeSettings#producedAt()}, one value per
 *   import, instead of the time of the task's transaction;</li>
 *   <li>a generated id is the 10-character base-62 form of {@code (i * K) mod 62^10}, so it is unique within the import and the
 *   same for a converted file again, instead of a random string;</li>
 *   <li>a line that is not a JSON object and a coordinate string that is not a JSON number fail instead of being stored;</li>
 *   <li>an invalid geometry whose crs names an EPSG or ESRI code other than 4326 fails, also if PostGIS does not know the code; the
 *   trigger stores it if the code is not in its {@code spatial_ref_sys}, because PostGIS then gives it the SRID 0;</li>
 *   <li>with {@link EncodeSettings.EntityPerLine#FeatureCollection}, each element of the line's {@code features} is one feature;</li>
 *   <li>validity before the precision reduction is decided by JTS, the trigger asks GEOS.</li>
 * </ul>
 * Any line that the trigger path would fail with, fails here with a {@link RowEncodingException}, whose message holds no feature
 * content.
 *
 * <p>One instance per thread: it reuses its buffers.</p>
 */
public final class RowEncoder {
  /**
   * The version of the rules this encoder applies. Raised whenever the output for some input changes, so that one import never
   * mixes rows of two encoder versions.
   */
  public static final int ENCODER_RULES_VERSION = 1;
  /**
   * The longest input line, PostgreSQL's limit for one JSONB value.
   */
  public static final int MAX_LINE_BYTES = 268_435_455;
  static final String XYZ_NS = "@ns:com:here:xyz";
  private static final char[] BASE62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz".toCharArray();
  private static final BigInteger ID_SPACE = BigInteger.valueOf(62).pow(10);
  //Coprime to 62, so that the generated ids do not look sequential and stay a bijection of i
  static final BigInteger ID_MULTIPLIER = BigInteger.valueOf(518_715_534_842_867_713L);
  private static final ObjectMapper MAPPER = JsonMapper.builder(JsonFactory.builder()
          //The limits must not reject what PostgreSQL accepts
          .streamReadConstraints(StreamReadConstraints.builder()
              .maxStringLength(Integer.MAX_VALUE)
              .maxNumberLength(Integer.MAX_VALUE)
              .maxNameLength(Integer.MAX_VALUE)
              .maxNestingDepth(Integer.MAX_VALUE)
              .maxDocumentLength(-1)
              .build())
          .streamWriteConstraints(StreamWriteConstraints.builder().maxNestingDepth(Integer.MAX_VALUE).build())
          .build())
      .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
      .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
      .enable(JsonGenerator.Feature.WRITE_BIGDECIMAL_AS_PLAIN)
      .nodeFactory(JsonNodeFactory.withExactBigDecimals(true))
      .build();
  private byte[] row = new byte[1 << 16];
  private int rowLength;

  /**
   * Encodes one input line into zero or more rows: none for a deleted feature, one per feature otherwise.
   *
   * @param line The bytes of the line, without its line end
   * @throws RowEncodingException If the line breaks a rule; rows of earlier features of the same line may have been written
   * @throws RowLimitExceededException If the sink has {@link RowSink#MAX_ROWS} rows already
   * @throws IOException If the sink fails
   */
  public void encodeLine(byte[] line, int offset, int length, EncodeSettings settings, RowSink sink)
      throws RowEncodingException, RowLimitExceededException, IOException {
    if (length > MAX_LINE_BYTES)
      throw new RowEncodingException(LINE_TOO_LONG, null);
    int invalidByte = firstInvalidUtf8Byte(line, offset, length);
    if (invalidByte >= 0)
      throw new RowEncodingException(INVALID_UTF8, "at byte " + invalidByte + " of the line");
    JsonNode root;
    try {
      root = MAPPER.readTree(line, offset, length);
      if (root != null && hasEscapes(line, offset, length))
        checkStrings(root);
    }
    catch (JsonProcessingException e) {
      JsonLocation location = e.getLocation();
      throw new RowEncodingException(INVALID_JSON, location == null || location.getByteOffset() < 0 ? null
          : "at byte " + location.getByteOffset() + " of the line");
    }
    catch (StackOverflowError e) {
      throw new RowEncodingException(INVALID_JSON, "nested too deeply");
    }
    if (root == null || !root.isObject())
      throw new RowEncodingException(NOT_AN_OBJECT, null);
    try {
      if (settings.entityPerLine() == FeatureCollection) {
        JsonNode features = root.get("features");
        if (features == null || !features.isArray())
          throw new RowEncodingException(INVALID_FEATURE_COLLECTION, null);
        for (JsonNode feature : features) {
          if (!feature.isObject())
            throw new RowEncodingException(INVALID_FEATURE_COLLECTION, "an element of features is not a JSON object");
          encodeFeature((ObjectNode) feature, settings, sink);
        }
      }
      else
        encodeFeature((ObjectNode) root, settings, sink);
    }
    catch (StackOverflowError e) {
      throw new RowEncodingException(INVALID_JSON, "nested too deeply");
    }
  }

  private void encodeFeature(ObjectNode feature, EncodeSettings settings, RowSink sink)
      throws RowEncodingException, RowLimitExceededException, IOException {
    //The deleted check reads the input before anything else, as the trigger does
    JsonNode inputProperties = feature.get("properties");
    JsonNode inputNamespace = inputProperties != null && inputProperties.isObject() ? inputProperties.get(XYZ_NS) : null;
    if (inputNamespace != null && inputNamespace.isObject() && isDeleted(inputNamespace.get("deleted"))) {
      sink.skipDeleted();
      return;
    }

    long i = (settings.fileNo() << 24) + sink.nextRowNo();
    JsonNode idNode = feature.get("id");
    boolean generatedId = idNode == null || idNode.isNull();
    String id = generatedId ? generatedId(i) : PgJsonText.text(idNode);

    ObjectNode properties = inputProperties != null && inputProperties.isObject() ? (ObjectNode) inputProperties
        : MAPPER.createObjectNode();
    ObjectNode meta = MAPPER.createObjectNode();
    meta.put("createdAt", settings.producedAt());
    meta.put("updatedAt", settings.producedAt());
    if (settings.retainMetadata()) {
      retain(meta, inputNamespace, "createdAt");
      retain(meta, inputNamespace, "updatedAt");
    }

    String geo = null;
    boolean invalidGeometry = false;
    JsonNode geometry = feature.get("geometry");
    if (geometry != null && !geometry.isNull()) {
      RowGeometry parsed = RowGeometry.fromGeoJson(geometry);
      int crsSrid = RowGeometry.crsSrid(geometry);
      invalidGeometry = !parsed.isValid();
      //The precision reduction gives a valid geometry the SRID 4326; the column type rejects an invalid one with an SRID other than 0
      if (invalidGeometry && crsSrid != 0 && crsSrid != RowGeometry.SRID)
        throw new RowEncodingException(UNSUPPORTED_CRS, null);
      geo = (invalidGeometry ? parsed : parsed.snap()).toHexEwkb();
    }

    feature.remove("bbox");
    feature.remove("geometry");
    feature.remove("id");
    feature.remove("type");
    feature.remove("properties");
    properties.set(XYZ_NS, meta);
    feature.put("id", id);
    feature.put("type", "Feature");
    feature.set("properties", properties);

    rowLength = 0;
    appendEscaped(id.getBytes(UTF_8));
    append((byte) '\t');
    appendEscaped(MAPPER.writeValueAsBytes(feature));
    append((byte) '\t');
    appendAscii(geo == null ? "\\N" : geo);
    append((byte) '\t');
    appendAscii(Long.toString(i));
    append((byte) '\n');
    sink.accept(row, rowLength, generatedId, invalidGeometry);
  }

  //(jsondata#>>'{properties,@ns:com:here:xyz,deleted}')::BOOLEAN IS TRUE of the trigger
  private static boolean isDeleted(JsonNode deleted) throws RowEncodingException {
    if (deleted == null || deleted.isNull())
      return false;
    if (deleted.isBoolean())
      return deleted.booleanValue();
    Boolean value = PgJsonText.parseBoolean(PgJsonText.text(deleted));
    if (value == null)
      throw new RowEncodingException(INVALID_DELETED, null);
    return value;
  }

  //coalesce(jsonb_set(meta, '{key}', (properties->'@ns:com:here:xyz'->>'key')::JSONB), meta) of the trigger
  private static void retain(ObjectNode meta, JsonNode namespace, String key) throws RowEncodingException {
    if (namespace == null || !namespace.isObject())
      return;
    JsonNode value = namespace.get(key);
    if (value == null || value.isNull())
      return;
    if (value.isTextual()) {
      byte[] text = value.textValue().getBytes(UTF_8);
      try {
        value = MAPPER.readTree(text);
        if (value != null && !value.isMissingNode())
          checkStrings(value);
      }
      catch (IOException | RowEncodingException e) {
        throw new RowEncodingException(INVALID_TIMESTAMP, key);
      }
      if (value == null || value.isMissingNode())
        throw new RowEncodingException(INVALID_TIMESTAMP, key);
    }
    meta.set(key, value);
  }

  /**
   * @return The generated id of the row with the given {@code i}: the 10-digit base-62 form of {@code (i * K) mod 62^10}
   */
  static String generatedId(long i) {
    long value = BigInteger.valueOf(i).multiply(ID_MULTIPLIER).mod(ID_SPACE).longValueExact();
    char[] id = new char[10];
    for (int d = 9; d >= 0; d--) {
      id[d] = BASE62[(int) (value % 62)];
      value /= 62;
    }
    return new String(id);
  }

  /**
   * Strict UTF-8 as PostgreSQL reads it: no NUL byte, no overlong form, no surrogate code point, nothing above U+10FFFF.
   *
   * @return The position of the first invalid byte relative to the offset, or -1
   */
  static int firstInvalidUtf8Byte(byte[] b, int offset, int length) {
    int end = offset + length;
    for (int p = offset; p < end; ) {
      int c = b[p] & 0xFF;
      if (c >= 0x01 && c <= 0x7F) {
        p++;
        continue;
      }
      int n;
      int min;
      if (c >= 0xC2 && c <= 0xDF) {
        n = 1;
        min = 0x80;
      }
      else if (c >= 0xE0 && c <= 0xEF) {
        n = 2;
        min = 0x800;
      }
      else if (c >= 0xF0 && c <= 0xF4) {
        n = 3;
        min = 0x10000;
      }
      else
        return p - offset;
      if (p + n >= end)
        return p - offset;
      int codePoint = c & (0x3F >> n);
      for (int k = 1; k <= n; k++) {
        int cc = b[p + k] & 0xFF;
        if ((cc & 0xC0) != 0x80)
          return p - offset;
        codePoint = (codePoint << 6) | (cc & 0x3F);
      }
      if (codePoint < min || codePoint > 0x10FFFF || (codePoint >= 0xD800 && codePoint <= 0xDFFF))
        return p - offset;
      p += n + 1;
    }
    return -1;
  }

  //Only an escape sequence can bring U+0000 or a lone surrogate into a string, the bytes were checked before
  private static boolean hasEscapes(byte[] b, int offset, int length) {
    for (int p = offset, end = offset + length - 1; p < end; p++)
      if (b[p] == '\\' && b[p + 1] == 'u')
        return true;
    return false;
  }

  private static void checkStrings(JsonNode root) throws RowEncodingException {
    Deque<JsonNode> pending = new ArrayDeque<>();
    pending.push(root);
    while (!pending.isEmpty()) {
      JsonNode node = pending.pop();
      if (node.isTextual())
        checkString(node.textValue());
      else if (node.isObject()) {
        for (Iterator<String> names = node.fieldNames(); names.hasNext(); )
          checkString(names.next());
        node.elements().forEachRemaining(pending::push);
      }
      else if (node.isArray())
        node.elements().forEachRemaining(pending::push);
    }
  }

  private static void checkString(String s) throws RowEncodingException {
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (c == 0)
        throw new RowEncodingException(NUL_CHARACTER, null);
      if (Character.isHighSurrogate(c)) {
        if (i + 1 < s.length() && Character.isLowSurrogate(s.charAt(i + 1)))
          i++;
        else
          throw new RowEncodingException(LONE_SURROGATE, null);
      }
      else if (Character.isLowSurrogate(c))
        throw new RowEncodingException(LONE_SURROGATE, null);
    }
  }

  //COPY text: \ as \\, newline as \n, carriage return as \r, tab as \t; the UTF-8 bytes of these never occur inside a sequence
  private void appendEscaped(byte[] bytes) {
    ensure(bytes.length * 2);
    for (byte b : bytes) {
      switch (b) {
        case '\\' -> {
          row[rowLength++] = '\\';
          row[rowLength++] = '\\';
        }
        case '\n' -> {
          row[rowLength++] = '\\';
          row[rowLength++] = 'n';
        }
        case '\r' -> {
          row[rowLength++] = '\\';
          row[rowLength++] = 'r';
        }
        case '\t' -> {
          row[rowLength++] = '\\';
          row[rowLength++] = 't';
        }
        default -> row[rowLength++] = b;
      }
    }
  }

  private void appendAscii(String s) {
    ensure(s.length());
    for (int i = 0; i < s.length(); i++)
      row[rowLength++] = (byte) s.charAt(i);
  }

  private void append(byte b) {
    ensure(1);
    row[rowLength++] = b;
  }

  private void ensure(int additional) {
    if (rowLength + additional > row.length) {
      long size = Math.max((long) row.length * 2, (long) rowLength + additional);
      byte[] grown = new byte[(int) Math.min(size, Integer.MAX_VALUE - 8)];
      System.arraycopy(row, 0, grown, 0, rowLength);
      row = grown;
    }
  }
}

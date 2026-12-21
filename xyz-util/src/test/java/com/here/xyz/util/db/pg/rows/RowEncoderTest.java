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

import static com.here.xyz.util.db.pg.rows.EncodeSettings.EntityPerLine.Feature;
import static com.here.xyz.util.db.pg.rows.EncodeSettings.EntityPerLine.FeatureCollection;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.here.xyz.util.db.pg.rows.RowEncodingException.Rule;
import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The rules of the row format version 1 in the {@link RowEncoder}, without a database. RowEncoderEquivalenceIT of xyz-job-steps
 * compares the rows with the ones of the import trigger.
 */
public class RowEncoderTest {
  private static final long T = 1_765_843_200_000L;
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final EncodeSettings SETTINGS = new EncodeSettings(false, T, Feature, 1);
  private static final EncodeSettings RETAIN = new EncodeSettings(true, T, Feature, 1);
  //A point that the snap changes, and a polygon that is invalid, so it is not snapped
  private static final String VALID_POINT = "\"type\":\"Point\",\"coordinates\":[0.123456789,1]";
  private static final String BOW_TIE = "\"type\":\"Polygon\",\"coordinates\":[[[0,0],[1,1],[1,0.000000001],[0,1],[0,0]]]";

  @Test
  public void contractExample() throws Exception {
    List<Row> rows = encode("{\"id\":\"a1\",\"type\":\"Feature\",\"geometry\":{\"type\":\"Point\",\"coordinates\":[8.5,50.5]},"
        + "\"properties\":{\"kind\":\"road\",\"@ns:com:here:xyz\":{\"createdAt\":1765843200000,\"updatedAt\":1765843200000}}}",
        RETAIN);

    assertEquals(1, rows.size());
    assertEquals("a1", rows.get(0).id);
    assertEquals(JSON.readTree("{\"id\": \"a1\", \"type\": \"Feature\", \"properties\": {\"kind\": \"road\", \"@ns:com:here:xyz\": "
        + "{\"createdAt\": 1765843200000, \"updatedAt\": 1765843200000}}}"), rows.get(0).jsondata());
    assertEquals("01010000a0e6100000000000000000214000000000004049400000000000000000", rows.get(0).geo.toLowerCase());
    assertEquals(16_777_217L, rows.get(0).i);
  }

  @Test
  public void copyTextEscaping() throws Exception {
    Capture sink = new Capture();
    new RowEncoder().encodeLine(bytes("{\"id\":\"a\\tb\\nc\\\\d\\re\",\"properties\":{\"p\":\"x\\ty\"}}"), 0,
        bytes("{\"id\":\"a\\tb\\nc\\\\d\\re\",\"properties\":{\"p\":\"x\\ty\"}}").length, SETTINGS, sink);
    String raw = sink.raw();

    assertTrue(raw.startsWith("a\\tb\\nc\\\\d\\re\t"), raw);
    //The JSON escape \t of the string is a backslash and a t, the backslash is doubled in COPY text
    assertTrue(raw.contains("\"x\\\\ty\""), raw);
    assertTrue(raw.endsWith("\t\\N\t16777217\n"), raw);
    assertEquals(1, raw.chars().filter(c -> c == '\n').count());
    assertEquals(3, raw.chars().filter(c -> c == '\t').count());
  }

  @Test
  public void documentShape() throws Exception {
    JsonNode jsondata = encode("{\"id\":\"f\",\"type\":\"Something\",\"bbox\":[1,2,3,4],\"geometry\":null,\"extra\":{\"k\":null},"
        + "\"properties\":{\"a\":null,\"@ns:com:here:xyz\":{\"version\":7,\"tags\":[\"t\"],\"deleted\":false}}}", SETTINGS)
        .get(0).jsondata();

    assertEquals(JSON.readTree("{\"id\":\"f\",\"type\":\"Feature\",\"extra\":{\"k\":null},\"properties\":{\"a\":null,"
        + "\"@ns:com:here:xyz\":{\"createdAt\":" + T + ",\"updatedAt\":" + T + "}}}"), jsondata);
  }

  @ParameterizedTest
  @ValueSource(strings = {"null", "\"text\"", "[1]", "3"})
  public void propertiesThatAreNoObjectBecomeAnObject(String properties) throws Exception {
    JsonNode jsondata = encode("{\"id\":\"f\",\"properties\":" + properties + "}", SETTINGS).get(0).jsondata();

    assertEquals(JSON.readTree("{\"@ns:com:here:xyz\":{\"createdAt\":" + T + ",\"updatedAt\":" + T + "}}"),
        jsondata.get("properties"));
  }

  @Test
  public void missingPropertiesGetTheNamespace() throws Exception {
    assertEquals(T, encode("{\"id\":\"f\"}", SETTINGS).get(0).jsondata().at("/properties/@ns:com:here:xyz/createdAt").asLong());
  }

  @ParameterizedTest
  @ValueSource(strings = {"true", "\"true\"", "\"t\"", "\"tr\"", "\"TRU\"", "\" TRUE \"", "\"y\"", "\"ye\"", "\"Yes\"", "\"on\"",
      "\"1\"", "1", "1e0", "\"\\ttrue\\n\""})
  public void deletedFeatureIsSkipped(String deleted) throws Exception {
    Capture sink = encodeInto("{\"id\":\"d\",\"properties\":{\"@ns:com:here:xyz\":{\"deleted\":" + deleted + "}}}", SETTINGS);

    assertEquals(0, sink.rows.size());
    assertEquals(1, sink.skippedDeleted());
  }

  @ParameterizedTest
  @ValueSource(strings = {"false", "null", "\"f\"", "\"FALSE\"", "\"n\"", "\"no\"", "\"of\"", "\"off\"", "\"0\"", "0", "-0"})
  public void notDeletedFeatureIsKept(String deleted) throws Exception {
    assertEquals(1, encode("{\"id\":\"d\",\"properties\":{\"@ns:com:here:xyz\":{\"deleted\":" + deleted + "}}}", SETTINGS).size());
  }

  @ParameterizedTest
  @ValueSource(strings = {"\"o\"", "\"1.0\"", "1.0", "2", "\"\"", "\" \"", "\"yess\"", "{}", "[]", "[true]", "\"truex\""})
  public void invalidDeletedValueFails(String deleted) {
    assertRule(Rule.INVALID_DELETED, "{\"id\":\"d\",\"properties\":{\"@ns:com:here:xyz\":{\"deleted\":" + deleted + "}}}", SETTINGS);
  }

  @Test
  public void deletedOfANamespaceThatIsNoObjectIsIgnored() throws Exception {
    assertEquals(1, encode("{\"id\":\"d\",\"properties\":{\"@ns:com:here:xyz\":[{\"deleted\":true}]}}", SETTINGS).size());
    assertEquals(1, encode("{\"id\":\"d\",\"properties\":[{\"@ns:com:here:xyz\":{\"deleted\":true}}]}", SETTINGS).size());
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '\'', value = {
      "\"abc\"|abc",
      "\"\"|''",
      "1e2|100",
      "1.50|1.50",
      "1.0e2|100",
      "-0|0",
      "12345678901234567890123|12345678901234567890123",
      "1.5e-3|0.0015",
      "true|true",
      "{\"b\":1,\"a\":2}|{\"a\": 2, \"b\": 1}",
      "{\"aa\":1,\"b\":{\"y\":[1,2.50],\"x\":\"q\\\"\\u0001\"}}|{\"b\": {\"x\": \"q\\\"\\u0001\", \"y\": [1, 2.50]}, \"aa\": 1}",
      "[1,\"x\",null]|[1, \"x\", null]",
      "{}|{}"
  })
  public void idTextPerJsonType(String id, String expected) throws Exception {
    Row row = encode("{\"id\":" + id + "}", SETTINGS).get(0);

    assertEquals(expected, row.id);
    assertEquals(expected, row.jsondata().get("id").textValue());
  }

  @Test
  public void generatedIdsAreDerivedFromI() throws Exception {
    Capture sink = encodeInto("{\"properties\":{}}", SETTINGS);
    new RowEncoder().encodeLine(bytes("{\"id\":null}"), 0, 11, SETTINGS, sink);

    assertEquals(2, sink.generatedIds());
    assertEquals(RowEncoder.generatedId(16_777_217L), sink.rows.get(0).id);
    assertEquals(RowEncoder.generatedId(16_777_218L), sink.rows.get(1).id);
    assertEquals(sink.rows.get(1).id, sink.rows.get(1).jsondata().get("id").textValue());
  }

  @Test
  public void generatedIdIsABijectionIntoTenBase62Characters() {
    assertEquals(BigInteger.ONE, RowEncoder.ID_MULTIPLIER.gcd(BigInteger.valueOf(62)));
    Set<String> ids = new HashSet<>();
    long[] samples = {1L << 24 | 1, (1L << 24) + 2, (1L << 24) + 3, (2L << 24) + 1, ((1L << 35) - 1 << 24) + ((1L << 24) - 1)};
    for (long i : samples) {
      String id = RowEncoder.generatedId(i);
      assertTrue(id.matches("[0-9A-Za-z]{10}"), id);
      assertTrue(ids.add(id));
    }
    assertEquals(RowEncoder.generatedId(16_777_217L), RowEncoder.generatedId(16_777_217L));
  }

  @Test
  public void timestampsWithoutRetain() throws Exception {
    JsonNode ns = encode("{\"id\":\"t\",\"properties\":{\"@ns:com:here:xyz\":{\"createdAt\":1,\"updatedAt\":2}}}", SETTINGS)
        .get(0).jsondata().at("/properties/@ns:com:here:xyz");

    assertEquals(JSON.readTree("{\"createdAt\":" + T + ",\"updatedAt\":" + T + "}"), ns);
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '\'', value = {
      "{\"createdAt\":1,\"updatedAt\":2}|{\"createdAt\":1,\"updatedAt\":2}",
      "{\"createdAt\":\"123\"}|{\"createdAt\":123,\"updatedAt\":" + T + "}",
      "{\"createdAt\":\" 12 \",\"updatedAt\":\"[1]\"}|{\"createdAt\":12,\"updatedAt\":[1]}",
      "{\"createdAt\":true,\"updatedAt\":{\"x\":1}}|{\"createdAt\":true,\"updatedAt\":{\"x\":1}}",
      "{\"createdAt\":null}|{\"createdAt\":" + T + ",\"updatedAt\":" + T + "}",
      "{\"createdAt\":\"null\"}|{\"createdAt\":null,\"updatedAt\":" + T + "}",
      "{}|{\"createdAt\":" + T + ",\"updatedAt\":" + T + "}",
      "[1]|{\"createdAt\":" + T + ",\"updatedAt\":" + T + "}",
      "\"x\"|{\"createdAt\":" + T + ",\"updatedAt\":" + T + "}"
  })
  public void retainedTimestamps(String namespace, String expected) throws Exception {
    assertEquals(JSON.readTree(expected), encode("{\"id\":\"t\",\"properties\":{\"@ns:com:here:xyz\":" + namespace + "}}", RETAIN)
        .get(0).jsondata().at("/properties/@ns:com:here:xyz"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"\"abc\"", "\"\"", "\"1 2\"", "\"\\\"\\\\u0000\\\"\""})
  public void retainedTimestampThatIsNoJsonTextFails(String value) {
    assertRule(Rule.INVALID_TIMESTAMP, "{\"id\":\"t\",\"properties\":{\"@ns:com:here:xyz\":{\"updatedAt\":" + value + "}}}", RETAIN);
  }

  @Test
  public void featureCollectionLineIsExpandedInOrder() throws Exception {
    Capture sink = encodeInto("{\"type\":\"FeatureCollection\",\"features\":[{\"id\":\"a\"},"
        + "{\"id\":\"x\",\"properties\":{\"@ns:com:here:xyz\":{\"deleted\":true}}},{\"id\":\"b\"}]}",
        new EncodeSettings(false, T, FeatureCollection, 3));

    assertEquals(List.of("a", "b"), sink.rows.stream().map(row -> row.id).toList());
    assertEquals(List.of((3L << 24) + 1, (3L << 24) + 2), sink.rows.stream().map(row -> row.i).toList());
    assertEquals(1, sink.skippedDeleted());
  }

  @ParameterizedTest
  @ValueSource(strings = {"{\"type\":\"FeatureCollection\"}", "{\"features\":{}}", "{\"features\":[1]}"})
  public void invalidFeatureCollectionLineFails(String line) {
    assertRule(Rule.INVALID_FEATURE_COLLECTION, line, new EncodeSettings(false, T, FeatureCollection, 1));
  }

  @Test
  public void featureCollectionLineIsOneFeatureWithEntityPerLineFeature() throws Exception {
    List<Row> rows = encode("{\"id\":\"c\",\"type\":\"FeatureCollection\",\"features\":[{\"id\":\"a\"}]}", SETTINGS);

    assertEquals(1, rows.size());
    assertEquals("Feature", rows.get(0).jsondata().get("type").textValue());
    assertTrue(rows.get(0).jsondata().has("features"));
  }

  @Test
  public void iFormulaAndBounds() throws Exception {
    long maxFileNo = (1L << 35) - 1;
    assertEquals((maxFileNo << 24) + 1, encode("{\"id\":\"a\"}", new EncodeSettings(false, T, Feature, maxFileNo)).get(0).i);
    assertTrue((maxFileNo << 24) + RowSink.MAX_ROWS < 1L << 59);
    assertThrows(IllegalArgumentException.class, () -> new EncodeSettings(false, T, Feature, 0));
    assertThrows(IllegalArgumentException.class, () -> new EncodeSettings(false, T, Feature, maxFileNo + 1));
  }

  @Test
  public void rowLimitOfAFile() throws Exception {
    Capture sink = new Capture(RowSink.MAX_ROWS - 1);
    byte[] line = bytes("{\"id\":\"a\"}");
    RowEncoder encoder = new RowEncoder();
    encoder.encodeLine(line, 0, line.length, SETTINGS, sink);
    assertEquals((1L << 24) + RowSink.MAX_ROWS, sink.rows.get(0).i);

    assertThrows(RowLimitExceededException.class, () -> encoder.encodeLine(line, 0, line.length, SETTINGS, sink));
    //A deleted feature takes no row number, so it does not hit the limit
    byte[] deleted = bytes("{\"properties\":{\"@ns:com:here:xyz\":{\"deleted\":true}}}");
    encoder.encodeLine(deleted, 0, deleted.length, SETTINGS, sink);
    assertEquals(1, sink.skippedDeleted());
  }

  @Test
  public void pointEwkb() throws Exception {
    assertEquals("01010000A0E6100000" + "000000000000F03F" + "0000000000000040" + "0000000000000840",
        geo("{\"type\":\"Point\",\"coordinates\":[1,2,3,4]}"));
    assertEquals("01010000A0E6100000" + "000000000000F87F".repeat(3), geo("{\"type\":\"Point\",\"coordinates\":[]}"));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "{\"type\":\"LineString\",\"coordinates\":[]}|01020000A0E610000000000000",
      "{\"type\":\"Polygon\",\"coordinates\":[]}|01030000A0E610000000000000",
      "{\"type\":\"Polygon\",\"coordinates\":[[]]}|01030000A0E610000000000000",
      "{\"type\":\"MultiPoint\",\"coordinates\":[]}|01040000A0E610000000000000",
      "{\"type\":\"MultiLineString\",\"coordinates\":[]}|01050000A0E610000000000000",
      "{\"type\":\"MultiPolygon\",\"coordinates\":[]}|01060000A0E610000000000000",
      "{\"type\":\"GeometryCollection\",\"geometries\":[]}|01070000A0E610000000000000"
  })
  public void emptyGeometryEwkb(String geometry, String expected) throws Exception {
    assertEquals(expected, geo(geometry));
  }

  @Test
  public void nestedEwkbHasTheZFlagAndNoSrid() throws Exception {
    assertEquals("01070000A0E6100000" + "01000000" + "0101000080" + "000000000000F03F" + "0000000000000040" + "0000000000000000",
        geo("{\"type\":\"GeometryCollection\",\"geometries\":[{\"type\":\"Point\",\"coordinates\":[1,2]}]}"));
    assertEquals("01040000A0E6100000" + "02000000" + "0101000080" + "000000000000F03F".repeat(2) + "0000000000000000"
            + "0101000080" + "000000000000F03F".repeat(2) + "0000000000000000",
        geo("{\"type\":\"multipoint\",\"coordinates\":[[1,1],[1,1]]}"));
  }

  @Test
  public void mixedDimensionsAndExtraOrdinates() throws Exception {
    assertEquals("01020000A0E6100000" + "02000000" + "000000000000F03F" + "0000000000000040" + "0000000000000000"
        + "0000000000000840" + "0000000000001040" + "0000000000001440",
        geo("{\"type\":\"LINESTRING\",\"coordinates\":[[1,2],[3,4,5,6]]}"));
  }

  @Test
  public void snapRoundsToTheGridAndRemovesRepeatedPoints() throws Exception {
    //1.000000004 and 1.000000001 both snap to 1, so the line collapses to one point and becomes empty
    assertEquals("01020000A0E610000000000000", geo("{\"type\":\"LineString\",\"coordinates\":[[1.000000004,1],[1.000000001,1]]}"));
    //A negative value that snaps to zero is written as +0
    assertEquals("01010000A0E6100000" + "0000000000000000" + "000000000000F03F" + "0000000000000000",
        geo("{\"type\":\"Point\",\"coordinates\":[-0.000000001,1,-0.000000004]}"));
    assertEquals(geo("{\"type\":\"Point\",\"coordinates\":[0.12345679,1]}"), geo("{\"type\":\"Point\",\"coordinates\":[0.123456789,1]}"));
  }

  @Test
  public void snapDropsCollapsedRingsAndMembers() throws Exception {
    String square = "[[0,0],[1,0],[1,1],[0,1],[0,0]]";
    String tinyHole = "[[0.5,0.5],[0.500000001,0.5],[0.500000001,0.500000001],[0.5,0.5]]";
    assertEquals(geo("{\"type\":\"Polygon\",\"coordinates\":[" + square + "]}"),
        geo("{\"type\":\"Polygon\",\"coordinates\":[" + square + "," + tinyHole + "]}"));
    assertEquals(geo("{\"type\":\"MultiLineString\",\"coordinates\":[[[0,0],[1,1]]]}"),
        geo("{\"type\":\"MultiLineString\",\"coordinates\":[[[0,0],[1,1]],[[5,5],[5.000000001,5]]]}"));
  }

  @Test
  public void invalidGeometryIsCountedAndNotSnapped() throws Exception {
    //A bow tie is invalid, so its coordinates stay as they are
    Capture sink = encodeInto("{\"id\":\"b\",\"geometry\":{\"type\":\"Polygon\",\"coordinates\":[[[0,0],[1,1],[1,0.000000001],"
        + "[0,1],[0,0]]]}}", SETTINGS);
    //An unclosed ring can not even be built
    byte[] unclosed = bytes("{\"id\":\"u\",\"geometry\":{\"type\":\"Polygon\",\"coordinates\":[[[0,0],[1,0],[1,1]]]}}");
    new RowEncoder().encodeLine(unclosed, 0, unclosed.length, SETTINGS, sink);

    assertEquals(2, sink.invalidGeometries());
    assertTrue(sink.rows.get(0).geo.contains(hex(0.000000001)), sink.rows.get(0).geo);
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {"\"1\"|1", "\"1e2\"|100", "\"-0\"|0", "\"2.50\"|2.5"})
  public void coordinateStringThatIsAJsonNumber(String string, double value) throws Exception {
    assertEquals(geo("{\"type\":\"Point\",\"coordinates\":[" + value + ",1]}"),
        geo("{\"type\":\"Point\",\"coordinates\":[" + string + ",1]}"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"\"0x10\"", "\"NaN\"", "\"inf\"", "\"a\"", "\"\"", "\" 1.5 \"", "\"1x\"", "\"01\"", "null", "true", "[1]"})
  public void otherCoordinateFails(String coordinate) {
    assertRule(Rule.INVALID_COORDINATE, "{\"geometry\":{\"type\":\"Point\",\"coordinates\":[" + coordinate + ",1]}}", SETTINGS);
  }

  @ParameterizedTest
  @ValueSource(strings = {"{\"type\":\"Point\"}", "{\"type\":\"Point\",\"coordinates\":[1]}", "{\"type\":\"Circle\",\"coordinates\":[]}",
      "{\"coordinates\":[1,2]}", "\"Point\"", "{\"type\":\"LineString\",\"coordinates\":[1,2]}",
      "{\"type\":\"GeometryCollection\"}"})
  public void invalidGeoJsonFails(String geometry) {
    assertRule(Rule.INVALID_GEOMETRY, "{\"geometry\":" + geometry + "}", SETTINGS);
  }

  /**
   * The crs members from which ST_GeomFromGeoJSON takes no SRID or one that the column makes 4326: a valid geometry is snapped, an
   * invalid one stored as it is, as without the member.
   */
  @ParameterizedTest
  @ValueSource(strings = {"\"crs\":null", "\"crs\":\"EPSG:3857\"", "\"crs\":[\"EPSG:3857\"]",
      "\"crs\":{\"properties\":{\"name\":\"EPSG:3857\"}}", "\"crs\":{\"type\":null,\"properties\":{\"name\":\"EPSG:3857\"}}",
      "\"crs\":{\"type\":\"name\"}", "\"crs\":{\"type\":\"name\",\"properties\":null}",
      "\"crs\":{\"type\":\"name\",\"properties\":\"EPSG:3857\"}", "\"crs\":{\"type\":\"name\",\"properties\":{\"href\":\"EPSG:3857\"}}",
      "\"crs\":{\"type\":\"link\",\"properties\":{\"href\":\"http://x\",\"type\":\"proj4\"}}",
      "\"Crs\":{\"type\":\"name\",\"properties\":{\"name\":\"EPSG:4326\"}}", "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":null}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"EPSG:4326\"}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"epsg:04326\"}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"urn:ogc:def:crs:EPSG::4326\"}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"urn:ogc:def:crs:OGC:1.3:CRS84\"}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"CRS:84\"}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"OGC:CRS84\"}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"EPSG::3857\"}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"x:3857\"}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"xEPSG:3857\"}}", "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":3857}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":true}}"})
  public void crsWithoutEffect(String crs) throws Exception {
    assertEquals(geo("{" + VALID_POINT + "}"), geo("{" + VALID_POINT + "," + crs + "}"));
    assertEquals(geo("{" + BOW_TIE + "}"), geo("{" + BOW_TIE + "," + crs + "}"));
  }

  /**
   * The crs names that give another SRID: a valid geometry is snapped and written under 4326, as today, where xyz_reduce_precision
   * sets 4326; an invalid one fails, as the column rejects its SRID today. PostGIS knows the EPSG and ESRI codes of its
   * spatial_ref_sys only, the encoder all of them: EPSG:900913 is unknown to PostGIS, so today an invalid geometry with it is stored.
   */
  @ParameterizedTest
  @ValueSource(strings = {"\"EPSG:3857\"", "\"epsg:3857\"", "\" EPSG:3857 \"", "\"epsg:3857x\"", "\"EPSG:3857:1\"", "\"ESRI:102100\"",
      "\"urn:ogc:def:crs:EPSG::3857\"", "\"urn:ogc:def:crs:EPSG:6.6:3857\"", "\"urn:x-ogc:def:crs:EPSG:3857\"",
      "\"URN:OGC:DEF:CRS:epsg::3857\"", "\"EPSG:900913 EPSG:3857\"", "{\"a\":\"EPSG:3857\"}", "[\"EPSG:3857\"]", "\"EPSG:900913\""})
  public void crsWithAnotherSridFailsOnlyAnInvalidGeometry(String name) throws Exception {
    String crs = "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":" + name + "}}";
    assertEquals(geo("{" + VALID_POINT + "}"), geo("{" + VALID_POINT + "," + crs + "}"));
    assertRule(Rule.UNSUPPORTED_CRS, "{\"geometry\":{" + BOW_TIE + "," + crs + "}}", SETTINGS);
  }

  @Test
  public void crsMembersAreFoundIgnoringCase() {
    assertRule(Rule.UNSUPPORTED_CRS, "{\"geometry\":{" + BOW_TIE + ",\"CRS\":{\"TYPE\":\"name\",\"Properties\":{\"NAME\":\"EPSG:3857\"}}}}",
        SETTINGS);
    assertRule(Rule.UNSUPPORTED_CRS, "{\"geometry\":{" + BOW_TIE + ",\"crs\":{\"type\":5,\"properties\":{\"name\":\"EPSG:3857\"}}}}",
        SETTINGS);
  }

  @Test
  public void crsOfAMemberOfAGeometryCollectionIsIgnored() throws Exception {
    String member = BOW_TIE + ",\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"EPSG:3857\"}}";
    assertEquals(geo("{\"type\":\"GeometryCollection\",\"geometries\":[{" + BOW_TIE + "}]}"),
        geo("{\"type\":\"GeometryCollection\",\"geometries\":[{" + member + "}]}"));
  }

  /**
   * The crs members that ST_GeomFromGeoJSON fails on: an empty crs object, empty properties ("invalid GeoJSON representation") and a
   * code beyond the integer range of its spatial_ref_sys lookup.
   */
  @ParameterizedTest
  @ValueSource(strings = {"\"crs\":{}", "\"crs\":{\"type\":\"name\",\"properties\":{}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"EPSG:99999999999\"}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"EPSG:3857 x:99999999999\"}}",
      "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"urn:ogc:def:crs:x::99999999999\"}}"})
  public void crsThatPostgisRejectsFails(String crs) {
    assertRule(Rule.INVALID_GEOMETRY, "{\"geometry\":{" + VALID_POINT + "," + crs + "}}", SETTINGS);
  }

  @Test
  public void missingAndNullGeometryGiveNoGeometry() throws Exception {
    assertEquals(null, encode("{\"id\":\"a\"}", SETTINGS).get(0).geo);
    assertEquals(null, encode("{\"id\":\"a\",\"geometry\":null}", SETTINGS).get(0).geo);
  }

  @ParameterizedTest
  @ValueSource(strings = {"[1,2]", "\"s\"", "1", "null"})
  public void lineThatIsNoObjectFails(String line) {
    assertRule(Rule.NOT_AN_OBJECT, line, SETTINGS);
  }

  @ParameterizedTest
  @ValueSource(strings = {"{\"a\":1", "{\"a\":1} {}", "{'a':1}", "{\"a\":NaN}", "{\"a\":01}"})
  public void invalidJsonFails(String line) {
    assertRule(Rule.INVALID_JSON, line, SETTINGS);
  }

  @Test
  public void strictUtf8() {
    assertRule(Rule.INVALID_UTF8, new byte[] {'{', '"', 'a', '"', ':', '"', (byte) 0xC3, '"', '}'}, SETTINGS);
    //An encoded surrogate (CESU-8)
    assertRule(Rule.INVALID_UTF8, new byte[] {'{', '"', 'a', '"', ':', '"', (byte) 0xED, (byte) 0xA0, (byte) 0x80, '"', '}'}, SETTINGS);
    //An overlong form of '/'
    assertRule(Rule.INVALID_UTF8, new byte[] {'{', '"', 'a', '"', ':', '"', (byte) 0xC0, (byte) 0xAF, '"', '}'}, SETTINGS);
    assertRule(Rule.INVALID_UTF8, new byte[] {'{', 0, '}'}, SETTINGS);
  }

  @Test
  public void nulAndLoneSurrogatesFail() throws Exception {
    assertRule(Rule.NUL_CHARACTER, "{\"a\":\"x\\u0000\"}", SETTINGS);
    assertRule(Rule.NUL_CHARACTER, "{\"\\u0000\":1}", SETTINGS);
    assertRule(Rule.LONE_SURROGATE, "{\"a\":\"\\ud800\"}", SETTINGS);
    assertRule(Rule.LONE_SURROGATE, "{\"a\":[\"\\udc00x\"]}", SETTINGS);
    assertEquals("\uD83D\uDE00", encode("{\"id\":\"\\ud83d\\ude00\"}", SETTINGS).get(0).id);
    assertEquals("\u00e4\uD83D\uDE00", encode("{\"id\":\"\u00e4\uD83D\uDE00\"}", SETTINGS).get(0).id);
  }

  @Test
  public void duplicateKeysKeepTheLastValue() throws Exception {
    assertEquals(2, encode("{\"id\":\"a\",\"properties\":{\"p\":1,\"p\":2}}", SETTINGS).get(0).jsondata().at("/properties/p").asInt());
  }

  @Test
  public void numbersStayDigitExactBeyondTheParserDefaults() throws Exception {
    String digits = "9".repeat(2_000);
    String raw = encodeInto("{\"id\":\"a\",\"properties\":{\"n\":" + digits + ".50,\"m\":1.0e2}}", SETTINGS).raw();

    assertTrue(raw.contains("\"n\":" + digits + ".50"), "digits lost");
    assertTrue(raw.contains("\"m\":100"), raw);
  }

  @Test
  public void messagesHoldNoContent() {
    RowEncodingException e = assertThrows(RowEncodingException.class,
        () -> new RowEncoder().encodeLine(bytes("{\"secret\": secretValue}"), 0, 23, SETTINGS, new Capture()));
    assertFalse(e.getMessage().contains("secret"), e.getMessage());
    assertEquals(Rule.INVALID_JSON, e.getRule());
  }

  @Test
  public void encoderRulesVersionIsOne() {
    assertEquals(1, RowEncoder.ENCODER_RULES_VERSION);
    assertNotEquals(RowEncoder.generatedId(16_777_217L), RowEncoder.generatedId(16_777_218L));
  }

  private static String hex(double d) {
    long v = Double.doubleToRawLongBits(d);
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < 8; i++)
      sb.append(String.format("%02X", (v >>> (8 * i)) & 0xFF));
    return sb.toString();
  }

  private static String geo(String geometry) throws Exception {
    return encode("{\"id\":\"g\",\"geometry\":" + geometry + "}", SETTINGS).get(0).geo;
  }

  private static void assertRule(Rule rule, String line, EncodeSettings settings) {
    assertRule(rule, bytes(line), settings);
  }

  private static void assertRule(Rule rule, byte[] line, EncodeSettings settings) {
    RowEncodingException e = assertThrows(RowEncodingException.class,
        () -> new RowEncoder().encodeLine(line, 0, line.length, settings, new Capture()));
    assertEquals(rule, e.getRule(), e.getMessage());
  }

  private static List<Row> encode(String line, EncodeSettings settings) throws Exception {
    return encodeInto(line, settings).rows;
  }

  private static Capture encodeInto(String line, EncodeSettings settings) throws Exception {
    Capture sink = new Capture();
    byte[] bytes = bytes(line);
    new RowEncoder().encodeLine(bytes, 0, bytes.length, settings, sink);
    return sink;
  }

  private static byte[] bytes(String s) {
    return s.getBytes(UTF_8);
  }

  private record Row(String id, String jsondataText, String geo, long i) {
    JsonNode jsondata() throws Exception {
      return JSON.readTree(jsondataText);
    }
  }

  private static class Capture extends RowSink {
    final List<Row> rows = new ArrayList<>();
    final ByteArrayOutputStream raw = new ByteArrayOutputStream();

    Capture() {}

    Capture(long rowsBefore) {
      super(rowsBefore);
    }

    @Override
    protected void writeRow(byte[] row, int offset, int length) {
      raw.write(row, offset, length);
      String text = new String(row, offset, length - 1, UTF_8);
      String[] columns = text.split("\t", -1);
      assertEquals(4, columns.length, text);
      rows.add(new Row(unescape(columns[0]), unescape(columns[1]), columns[2].equals("\\N") ? null : columns[2],
          Long.parseLong(columns[3])));
    }

    String raw() {
      return raw.toString(UTF_8);
    }

    private static String unescape(String s) {
      StringBuilder sb = new StringBuilder();
      for (int i = 0; i < s.length(); i++) {
        char c = s.charAt(i);
        if (c == '\\') {
          char d = s.charAt(++i);
          sb.append(switch (d) {
            case 'n' -> '\n';
            case 'r' -> '\r';
            case 't' -> '\t';
            default -> d;
          });
        }
        else
          sb.append(c);
      }
      return sb.toString();
    }
  }
}

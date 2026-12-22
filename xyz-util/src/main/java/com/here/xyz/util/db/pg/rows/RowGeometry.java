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

import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.INVALID_COORDINATE;
import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.INVALID_GEOMETRY;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.PrecisionModel;

/**
 * A 3D geometry as {@code ST_Force3D(ST_GeomFromGeoJSON(...))} gives it, with the precision reduction of
 * {@code xyz_reduce_precision}: only if the geometry is valid (decided by JTS here, by GEOS in the database), x, y and z are snapped
 * to the 1e-8 grid like {@code ST_SnapToGrid} does it (round half even, repeated points removed, collapsed lines emptied,
 * collapsed rings and empty members dropped). Written as hex EWKB: little endian, the Z flag on every geometry, the SRID 4326 on
 * the outermost one.
 */
final class RowGeometry {
  static final int SRID = 4326;
  private static final int POINT = 1, LINESTRING = 2, POLYGON = 3, MULTIPOINT = 4, MULTILINESTRING = 5, MULTIPOLYGON = 6,
      COLLECTION = 7;
  private static final double GRID = 0.00000001;
  private static final GeometryFactory FACTORY = new GeometryFactory(new PrecisionModel(), SRID);
  private static final char[] HEX = "0123456789ABCDEF".toCharArray();
  //The patterns of getSRIDbySRS in PostGIS, which matches them with the flags "gi"
  private static final Pattern SRS_CODE = Pattern.compile("([A-Za-z]+):([0-9]+)");
  private static final Pattern SRS_URN = Pattern.compile("urn:ogc:def:crs:([a-z]+):.*:([0-9]+)", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
  private static final BigInteger MAX_SRS_CODE = BigInteger.valueOf(Integer.MAX_VALUE);
  private final int type;
  //POINT: one array (empty for an empty point); LINESTRING: one array; POLYGON: the rings. Each array is x, y, z, x, y, z, ...
  private final List<double[]> arrays;
  //MULTI* and COLLECTION
  private final List<RowGeometry> parts;

  private RowGeometry(int type, List<double[]> arrays, List<RowGeometry> parts) {
    this.type = type;
    this.arrays = arrays;
    this.parts = parts;
  }

  /**
   * Reads a GeoJSON geometry as PostGIS does: the type in any case, x, y and z of a position (further ordinates are ignored, a
   * missing z is 0), empty coordinates give an empty geometry, a polygon's empty rings are skipped. Unlike PostGIS, a coordinate
   * that is a string must be a JSON number literal. The crs is read by {@link #crsSrid(JsonNode)}.
   */
  static RowGeometry fromGeoJson(JsonNode geometry) throws RowEncodingException {
    if (!geometry.isObject())
      throw new RowEncodingException(INVALID_GEOMETRY, "the geometry is not a JSON object");
    return parse(geometry);
  }

  private static RowGeometry parse(JsonNode geometry) throws RowEncodingException {
    if (!geometry.isObject())
      throw new RowEncodingException(INVALID_GEOMETRY, "a member of a GeometryCollection is not a JSON object");
    JsonNode typeNode = geometry.get("type");
    if (typeNode == null || !typeNode.isTextual())
      throw new RowEncodingException(INVALID_GEOMETRY, "the geometry has no type");
    String type = typeNode.textValue().toLowerCase(Locale.ROOT);
    if (type.equals("geometrycollection")) {
      JsonNode geometries = geometry.get("geometries");
      if (geometries == null || !geometries.isArray())
        throw new RowEncodingException(INVALID_GEOMETRY, "the GeometryCollection has no array geometries");
      List<RowGeometry> parts = new ArrayList<>();
      for (JsonNode part : geometries)
        parts.add(parse(part));
      return new RowGeometry(COLLECTION, null, parts);
    }
    JsonNode c = geometry.get("coordinates");
    if (c == null || !c.isArray())
      throw new RowEncodingException(INVALID_GEOMETRY, "the geometry has no array coordinates");
    return switch (type) {
      case "point" -> point(c);
      case "linestring" -> new RowGeometry(LINESTRING, List.of(positions(c)), null);
      case "polygon" -> polygon(c);
      case "multipoint" -> {
        List<RowGeometry> parts = new ArrayList<>();
        for (JsonNode p : c)
          parts.add(point(array(p)));
        yield new RowGeometry(MULTIPOINT, null, parts);
      }
      case "multilinestring" -> {
        List<RowGeometry> parts = new ArrayList<>();
        for (JsonNode p : c)
          parts.add(new RowGeometry(LINESTRING, List.of(positions(array(p))), null));
        yield new RowGeometry(MULTILINESTRING, null, parts);
      }
      case "multipolygon" -> {
        List<RowGeometry> parts = new ArrayList<>();
        for (JsonNode p : c)
          parts.add(polygon(array(p)));
        yield new RowGeometry(MULTIPOLYGON, null, parts);
      }
      default -> throw new RowEncodingException(INVALID_GEOMETRY, "the geometry type is unknown");
    };
  }

  /**
   * The SRID that {@code ST_GeomFromGeoJSON} takes from the crs member of the given geometry: 4326 without a crs, 0 for a crs whose
   * name holds no code. Only the outermost geometry's crs counts. As in PostGIS, the members crs, type, properties and name are found
   * ignoring the case, a member that is JSON null counts as missing, and a crs without type has no effect; an empty crs object, empty
   * properties and a code beyond the integer range fail. The name (the content of a string, the JSON text of any other value) gives
   * the code of the first {@code <authority>:<code>} with the authority EPSG or ESRI, else of
   * {@code urn:ogc:def:crs:<authority>:...:<code>} with such an authority. PostGIS takes only the codes of its spatial_ref_sys,
   * this method every EPSG and ESRI code.
   */
  static int crsSrid(JsonNode geometry) throws RowEncodingException {
    JsonNode crs = member(geometry, "crs");
    if (crs == null || !crs.isObject())
      return SRID;
    if (crs.isEmpty())
      throw new RowEncodingException(INVALID_GEOMETRY, "the crs is an empty object");
    if (member(crs, "type") == null)
      return SRID;
    JsonNode properties = member(crs, "properties");
    if (properties == null || !properties.isObject())
      return SRID;
    if (properties.isEmpty())
      throw new RowEncodingException(INVALID_GEOMETRY, "the properties of the crs are an empty object");
    JsonNode name = member(properties, "name");
    if (name == null)
      return SRID;
    return sridBySrs(name.isTextual() ? name.textValue() : name.toString());
  }

  //findMemberByName of PostGIS: the first member whose name equals the given one ignoring the ASCII case
  private static JsonNode member(JsonNode object, String name) {
    if (!object.isObject())
      return null;
    for (Iterator<Map.Entry<String, JsonNode>> fields = object.fields(); fields.hasNext(); ) {
      Map.Entry<String, JsonNode> field = fields.next();
      if (equalsIgnoringAsciiCase(field.getKey(), name))
        return field.getValue().isNull() ? null : field.getValue();
    }
    return null;
  }

  private static boolean equalsIgnoringAsciiCase(String a, String b) {
    if (a.length() != b.length())
      return false;
    for (int k = 0; k < a.length(); k++)
      if (asciiLowerCase(a.charAt(k)) != asciiLowerCase(b.charAt(k)))
        return false;
    return true;
  }

  private static char asciiLowerCase(char c) {
    return c >= 'A' && c <= 'Z' ? (char) (c + ('a' - 'A')) : c;
  }

  //getSRIDbySRS of PostGIS, with every EPSG and ESRI code instead of its spatial_ref_sys; it casts the code of every match to an integer
  private static int sridBySrs(String srs) throws RowEncodingException {
    Integer srid = null;
    Matcher match = SRS_CODE.matcher(srs);
    while (match.find()) {
      int code = srsCode(match.group(2));
      if (srid == null && isSrsAuthority(match.group(1)))
        srid = code;
    }
    if (srid != null)
      return srid;
    match = SRS_URN.matcher(srs);
    if (match.find()) {
      int code = srsCode(match.group(2));
      if (isSrsAuthority(match.group(1)))
        return code;
    }
    return 0;
  }

  private static int srsCode(String digits) throws RowEncodingException {
    BigInteger code = new BigInteger(digits);
    if (code.compareTo(MAX_SRS_CODE) > 0)
      throw new RowEncodingException(INVALID_GEOMETRY, "the code of the crs is beyond the integer range");
    return code.intValue();
  }

  private static boolean isSrsAuthority(String authority) {
    return authority.equalsIgnoreCase("EPSG") || authority.equalsIgnoreCase("ESRI");
  }

  private static JsonNode array(JsonNode node) throws RowEncodingException {
    if (!node.isArray())
      throw new RowEncodingException(INVALID_GEOMETRY, "an element of coordinates is not an array");
    return node;
  }

  private static RowGeometry point(JsonNode c) throws RowEncodingException {
    if (c.isEmpty())
      return new RowGeometry(POINT, List.of(new double[0]), null);
    double[] a = new double[3];
    position(c, a, 0);
    return new RowGeometry(POINT, List.of(a), null);
  }

  private static RowGeometry polygon(JsonNode c) throws RowEncodingException {
    List<double[]> rings = new ArrayList<>();
    for (int r = 0; r < c.size(); r++) {
      double[] ring = positions(array(c.get(r)));
      if (ring.length == 0) {
        //PostGIS skips empty rings; without an outer ring, the holes do not matter
        if (r == 0)
          break;
        continue;
      }
      rings.add(ring);
    }
    return new RowGeometry(POLYGON, rings, null);
  }

  private static double[] positions(JsonNode c) throws RowEncodingException {
    double[] a = new double[c.size() * 3];
    for (int i = 0; i < c.size(); i++)
      position(array(c.get(i)), a, 3 * i);
    return a;
  }

  private static void position(JsonNode p, double[] a, int offset) throws RowEncodingException {
    if (p.size() < 2)
      throw new RowEncodingException(INVALID_GEOMETRY, "a position has less than two ordinates");
    a[offset] = ordinate(p.get(0));
    a[offset + 1] = ordinate(p.get(1));
    a[offset + 2] = p.size() > 2 ? ordinate(p.get(2)) : 0d;
  }

  private static double ordinate(JsonNode o) throws RowEncodingException {
    if (o.isNumber())
      return o.doubleValue();
    if (o.isTextual()) {
      String s = o.textValue();
      if (isJsonNumber(s))
        return new BigDecimal(s).doubleValue();
    }
    throw new RowEncodingException(INVALID_COORDINATE, null);
  }

  //-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?
  static boolean isJsonNumber(String s) {
    int i = 0, n = s.length();
    if (i < n && s.charAt(i) == '-')
      i++;
    if (i >= n)
      return false;
    if (s.charAt(i) == '0')
      i++;
    else if (s.charAt(i) >= '1' && s.charAt(i) <= '9')
      while (i < n && s.charAt(i) >= '0' && s.charAt(i) <= '9')
        i++;
    else
      return false;
    if (i < n && s.charAt(i) == '.') {
      int start = ++i;
      while (i < n && s.charAt(i) >= '0' && s.charAt(i) <= '9')
        i++;
      if (i == start)
        return false;
    }
    if (i < n && (s.charAt(i) == 'e' || s.charAt(i) == 'E')) {
      i++;
      if (i < n && (s.charAt(i) == '+' || s.charAt(i) == '-'))
        i++;
      int start = i;
      while (i < n && s.charAt(i) >= '0' && s.charAt(i) <= '9')
        i++;
      if (i == start)
        return false;
    }
    return i == n;
  }

  /**
   * @return Whether JTS considers the geometry valid (2D); a geometry JTS cannot build is invalid, as for GEOS
   */
  boolean isValid() {
    try {
      return toJts().isValid();
    }
    catch (RuntimeException e) {
      return false;
    }
  }

  /**
   * {@code ST_SnapToGrid} to 1e-8 in x, y and z: each ordinate becomes {@code rint(v / 1e-8) * 1e-8 + 0.0}.
   */
  RowGeometry snap() {
    switch (type) {
      case POINT:
        return new RowGeometry(POINT, List.of(snapArray(arrays.get(0), false)), null);
      case LINESTRING: {
        double[] a = snapArray(arrays.get(0), true);
        return new RowGeometry(LINESTRING, List.of(a.length < 6 ? new double[0] : a), null);
      }
      case POLYGON: {
        List<double[]> rings = new ArrayList<>();
        for (int r = 0; r < arrays.size(); r++) {
          double[] a = snapArray(arrays.get(r), true);
          if (a.length < 12) {
            if (r == 0)
              return new RowGeometry(POLYGON, new ArrayList<>(), null);
            continue;
          }
          rings.add(a);
        }
        return new RowGeometry(POLYGON, rings, null);
      }
      default: {
        List<RowGeometry> snapped = new ArrayList<>();
        for (RowGeometry p : parts) {
          RowGeometry s = p.snap();
          if (!s.isEmpty())
            snapped.add(s);
        }
        return new RowGeometry(type, null, snapped);
      }
    }
  }

  private boolean isEmpty() {
    if (parts != null)
      return parts.isEmpty();
    return arrays.isEmpty() || arrays.get(0).length == 0;
  }

  private static double[] snapArray(double[] a, boolean removeRepeated) {
    double[] o = new double[a.length];
    int n = 0;
    for (int i = 0; i < a.length; i += 3) {
      double x = Math.rint(a[i] / GRID) * GRID + 0d;
      double y = Math.rint(a[i + 1] / GRID) * GRID + 0d;
      double z = Math.rint(a[i + 2] / GRID) * GRID + 0d;
      if (removeRepeated && n > 0 && o[n - 3] == x && o[n - 2] == y && o[n - 1] == z)
        continue;
      o[n++] = x;
      o[n++] = y;
      o[n++] = z;
    }
    return n == o.length ? o : Arrays.copyOf(o, n);
  }

  private Geometry toJts() {
    return switch (type) {
      case POINT -> arrays.get(0).length == 0 ? FACTORY.createPoint() : FACTORY.createPoint(coordinates(arrays.get(0))[0]);
      case LINESTRING -> FACTORY.createLineString(coordinates(arrays.get(0)));
      case POLYGON -> {
        if (arrays.isEmpty())
          yield FACTORY.createPolygon();
        LinearRing shell = FACTORY.createLinearRing(coordinates(arrays.get(0)));
        LinearRing[] holes = new LinearRing[arrays.size() - 1];
        for (int i = 1; i < arrays.size(); i++)
          holes[i - 1] = FACTORY.createLinearRing(coordinates(arrays.get(i)));
        yield FACTORY.createPolygon(shell, holes);
      }
      default -> {
        Geometry[] g = new Geometry[parts.size()];
        for (int i = 0; i < g.length; i++)
          g[i] = parts.get(i).toJts();
        yield switch (type) {
          case MULTIPOINT -> FACTORY.createMultiPoint(Arrays.copyOf(g, g.length, Point[].class));
          case MULTILINESTRING -> FACTORY.createMultiLineString(Arrays.copyOf(g, g.length, LineString[].class));
          case MULTIPOLYGON -> FACTORY.createMultiPolygon(Arrays.copyOf(g, g.length, Polygon[].class));
          default -> FACTORY.createGeometryCollection(g);
        };
      }
    };
  }

  private static Coordinate[] coordinates(double[] a) {
    Coordinate[] c = new Coordinate[a.length / 3];
    for (int i = 0; i < c.length; i++)
      c[i] = new Coordinate(a[3 * i], a[3 * i + 1], a[3 * i + 2]);
    return c;
  }

  String toHexEwkb() {
    StringBuilder sb = new StringBuilder(64);
    write(sb, true);
    return sb.toString();
  }

  private void write(StringBuilder sb, boolean outer) {
    sb.append("01");
    writeInt(sb, type | 0x80000000 | (outer ? 0x20000000 : 0));
    if (outer)
      writeInt(sb, SRID);
    switch (type) {
      case POINT -> {
        double[] a = arrays.get(0);
        if (a.length == 0) {
          writeDouble(sb, Double.NaN);
          writeDouble(sb, Double.NaN);
          writeDouble(sb, Double.NaN);
        }
        else
          writePoints(sb, a, false);
      }
      case LINESTRING -> writePoints(sb, arrays.get(0), true);
      case POLYGON -> {
        writeInt(sb, arrays.size());
        for (double[] ring : arrays)
          writePoints(sb, ring, true);
      }
      default -> {
        writeInt(sb, parts.size());
        for (RowGeometry p : parts)
          p.write(sb, false);
      }
    }
  }

  private static void writePoints(StringBuilder sb, double[] a, boolean withCount) {
    if (withCount)
      writeInt(sb, a.length / 3);
    for (double d : a)
      writeDouble(sb, d);
  }

  private static void writeInt(StringBuilder sb, int v) {
    for (int i = 0; i < 4; i++) {
      int b = (v >>> (8 * i)) & 0xFF;
      sb.append(HEX[b >> 4]).append(HEX[b & 0xF]);
    }
  }

  private static void writeDouble(StringBuilder sb, double d) {
    long v = Double.doubleToRawLongBits(d);
    for (int i = 0; i < 8; i++) {
      int b = (int) ((v >>> (8 * i)) & 0xFF);
      sb.append(HEX[b >> 4]).append(HEX[b & 0xF]);
    }
  }
}

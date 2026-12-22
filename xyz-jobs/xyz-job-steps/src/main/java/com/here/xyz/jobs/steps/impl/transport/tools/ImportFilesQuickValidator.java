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

package com.here.xyz.jobs.steps.impl.transport.tools;

import static com.here.xyz.Payload.isGzipped;

import com.amazonaws.AmazonServiceException;
import com.amazonaws.util.CountingInputStream;
import com.fasterxml.jackson.core.JacksonException;
import com.here.xyz.Typed;
import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.steps.S3DataFile;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.EntityPerLine;
import com.here.xyz.jobs.util.S3Client;
import com.here.xyz.models.geojson.implementation.Feature;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.GZIPInputStream;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.locationtech.jts.io.ParseException;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

public class ImportFilesQuickValidator {
  private static final Logger logger = LogManager.getLogger();
  private static final int VALIDATE_LINE_MAX_LINE_SIZE_BYTES = 4 * 1024 * 1024;
  private static final String RE_UPLOAD_HINT = "\nPlease re-upload the input files in the correct format using the already provided upload-urls!";

  public static void validate(S3DataFile s3File, EntityPerLine entityPerLine) throws ValidationException {
    validateCompression(s3File);
    try {
      validateFirstCSVLine(s3File, entityPerLine);
    }
    catch (IOException e) {
      throw new ValidationException("Input could not be read.", e);
    }
  }

  /**
   * Checks that the database import can read the file if it is gzip-compressed.
   * The import (aws_s3.table_import_from_s3) only decompresses a file whose S3 object has the metadata "Content-Encoding: gzip".
   * Otherwise, it reads the compressed bytes as text and fails with "invalid byte sequence for encoding UTF8: 0x8b".
   * Such a file is detected by the gzip magic bytes (0x1f 0x8b) at its start.
   */
  public static void validateCompression(S3DataFile s3File) throws ValidationException {
    ResponseInputStream<GetObjectResponse> s3InputStream = S3Client.getInstance(s3File.getS3Bucket())
        .streamObjectContent(s3File.getS3Key());
    try {
      if (isGzipped(s3InputStream.readNBytes(2)) && !"gzip".equalsIgnoreCase(s3InputStream.response().contentEncoding()))
        throw new ValidationException("File " + s3File.getS3Key() + " is gzip-compressed, but its S3 object has no "
            + "'Content-Encoding: gzip' metadata. Upload it with that header, or upload it uncompressed.");
    }
    catch (IOException e) {
      throw new ValidationException("Input could not be read.", e);
    }
    finally {
      try {
        S3Client.abortS3Streaming(s3InputStream);
      }
      catch (IOException e) {
        logger.warn("Error closing the S3 stream of file {}", s3File.getS3Key(), e);
      }
    }
  }

  /**
   * The start of a row file (format ROWS_JSONB_V1), as read by {@link #readRowsFileHead(S3DataFile)}.
   *
   * @param prefix The first bytes of the object, at most 4 MiB + 1
   * @param wholeObject Whether the prefix is the whole object
   * @param contentEncoding The Content-Encoding metadata of the object, or {@code null}
   */
  public record RowsFileHead(byte[] prefix, boolean wholeObject, String contentEncoding) {}

  /**
   * Reads the start of a row file for {@link #checkRowsFileHead(String, RowsFileHead)}. It checks nothing, so that a caller can tell
   * a failed read, which is transient, from a broken file, which is a content error.
   *
   * @throws IOException or an SDK exception of the S3 client, if the object cannot be read
   */
  public static RowsFileHead readRowsFileHead(S3DataFile s3File) throws IOException {
    //No range: the read is bounded by stopping it, as in validateCompression()
    ResponseInputStream<GetObjectResponse> s3InputStream = S3Client.getInstance(s3File.getS3Bucket())
        .streamObjectContent(s3File.getS3Key());
    try {
      byte[] prefix = s3InputStream.readNBytes(VALIDATE_LINE_MAX_LINE_SIZE_BYTES + 1);
      return new RowsFileHead(prefix, prefix.length < VALIDATE_LINE_MAX_LINE_SIZE_BYTES + 1, s3InputStream.response().contentEncoding());
    }
    finally {
      try {
        S3Client.abortS3Streaming(s3InputStream);
      }
      catch (IOException e) {
        logger.warn("Error closing the S3 stream of file {}", s3File.getS3Key(), e);
      }
    }
  }

  /**
   * Checks the start of a row file: it must be uncompressed and its first line must be a valid row ({@link #checkRowsLine(String)}).
   * A first line which is longer than the prefix is not checked: the COPY checks every line.
   *
   * @param objectName The name of the object, for the messages
   * @return One message per broken rule, each naming the object; empty if the start of the file is valid
   */
  public static List<String> checkRowsFileHead(String objectName, RowsFileHead head) {
    List<String> messages = new ArrayList<>();
    if (head.contentEncoding() != null && !head.contentEncoding().isBlank())
      messages.add("Row file " + objectName + " has the metadata 'Content-Encoding: " + head.contentEncoding()
          + "', but row files must be uncompressed and without it.");
    if (isGzipped(head.prefix()))
      messages.add("Row file " + objectName + " starts with the gzip bytes 1f 8b, but row files must be uncompressed.");
    if (!messages.isEmpty())
      return messages;

    byte[] prefix = head.prefix();
    int lineEnd = 0;
    while (lineEnd < prefix.length && prefix[lineEnd] != '\n')
      lineEnd++;
    if (lineEnd == prefix.length) {
      if (head.wholeObject())
        messages.add("Row file " + objectName + ": the last line does not end with \\n.");
      else
        logger.info("Row file {}: first line longer than 4 MiB, field count left to the COPY", objectName);
      return messages;
    }
    for (String message : checkRowsLine(new String(prefix, 0, lineEnd + 1, StandardCharsets.UTF_8)))
      messages.add("Row file " + objectName + ": " + message);
    return messages;
  }

  /**
   * Checks one line of a row file: four tab-separated fields ({@code id}, {@code jsondata}, {@code geo}, {@code i}), ending with
   * {@code \n} and not {@code \r\n}, the fourth a positive integer. The messages contain no content of the line.
   *
   * @param line The line including its line ending
   * @return One message per broken rule; empty if the line is valid
   */
  public static List<String> checkRowsLine(String line) {
    List<String> messages = new ArrayList<>();
    String content = line;
    if (line.endsWith("\r\n")) {
      messages.add("the line ends with \\r\\n, expected \\n.");
      content = line.substring(0, line.length() - 2);
    }
    else if (line.endsWith("\n"))
      content = line.substring(0, line.length() - 1);
    else
      messages.add("the line does not end with \\n.");

    String[] fields = content.split("\t", -1);
    if (fields.length != 4)
      messages.add("the line has " + fields.length + " tab-separated fields, expected 4 (id, jsondata, geo, i).");
    else if (!isPositiveLong(fields[3]))
      messages.add("the fourth field (i) is not a positive integer.");
    return messages;
  }

  private static boolean isPositiveLong(String value) {
    try {
      return Long.parseLong(value) > 0;
    }
    catch (NumberFormatException e) {
      return false;
    }
  }

  private static void validateFirstCSVLine(S3DataFile s3File, EntityPerLine entityPerLine)
      throws IOException, ValidationException {

    logger.info("Validating first line of file {} ", s3File.getS3Key());
    S3Client client = S3Client.getInstance(s3File.getS3Bucket());
    StringBuilder line = new StringBuilder();

    ResponseInputStream s3InputStream = client.streamObjectContent(s3File.getS3Key(), 0, VALIDATE_LINE_MAX_LINE_SIZE_BYTES);
    InputStream decompressed = s3File.isCompressed() ? new GZIPInputStream(s3InputStream) : s3InputStream;
    CountingInputStream countingStream = new CountingInputStream(decompressed);

    try (BufferedReader reader = new BufferedReader(new InputStreamReader(countingStream, StandardCharsets.UTF_8))) {
      int ch;

      while ((ch = reader.read()) != -1) {
        line.append((char) ch);

        if (ch == '\n' || ch == '\r') {
          ImportFilesQuickValidator.validateCSVLine(line.toString(), entityPerLine);
          logger.info("Validation finished {} ", s3File.getS3Key());
          S3Client.abortS3Streaming(s3InputStream);
          return;
        }

        if (countingStream.getByteCount() >= VALIDATE_LINE_MAX_LINE_SIZE_BYTES) {
          logger.info("Validation finished {} ", s3File.getS3Key());
          S3Client.abortS3Streaming(s3InputStream);
          throw new IllegalStateException("No newline found within 4MB decompressed limit.");
        }
      }

      if (line.length() > 0) {
        ImportFilesQuickValidator.validateCSVLine(line.toString(), entityPerLine);
        return;
      }

      throw new IllegalStateException("No data found in file.");
    }
    catch (AmazonServiceException e) {
      if (e.getErrorCode().equalsIgnoreCase("InvalidRange")) {
        // The file might be smaller than the requested range
        ImportFilesQuickValidator.validateCSVLine(line.toString(), entityPerLine);
        return;
      }
      throw e;
    }
  }

  private static void validateCSVLine(String csvLine, EntityPerLine entityPerLine) throws ValidationException {
    if (csvLine != null && csvLine.endsWith("\r\n"))
      csvLine = csvLine.substring(0, csvLine.length() - 3);
    else if (csvLine != null && (csvLine.endsWith("\n") || csvLine.endsWith("\r")))
      csvLine = csvLine.substring(0, csvLine.length() - 1);

    validateGeoJSON(csvLine, entityPerLine);
  }

  private static void validateGeoJSON(String geoJson, EntityPerLine entityPerLine) throws ValidationException {
    try {
      //Try to deserialize into the target model
      XyzSerializable.deserialize(geoJson, (Class<? extends Typed>) (entityPerLine == EntityPerLine.Feature ? Feature.class : FeatureCollection.class));
    }
    catch (Exception e) {
      transformException(e);
    }
  }

  private static void transformException(Exception e) throws ValidationException {
    Throwable cause = e.getCause();
    if (e instanceof ParseException || e instanceof IllegalArgumentException)
      throw new ValidationException("Bad WKB encoding! " + (cause != null ? cause.toString() : "") + RE_UPLOAD_HINT);
    else if (e instanceof JacksonException)
      throw new ValidationException("Bad JSON encoding! " + (cause != null ? cause.toString() : "") + RE_UPLOAD_HINT);
    else
      throw new ValidationException("Not able to validate! " + (cause != null ? cause.toString() : "") + RE_UPLOAD_HINT);
  }
}

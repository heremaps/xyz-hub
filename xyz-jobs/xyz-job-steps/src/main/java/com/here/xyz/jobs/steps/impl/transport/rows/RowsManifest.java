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

package com.here.xyz.jobs.steps.impl.transport.rows;

import static com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * The manifest of the row files of an import into an empty layer ({@code _manifest.json}, row format version 1). The conversion step
 * writes it last, after all row files, and the import reads and validates it before it loads the files.
 *
 * <p>The fields are boxed, so that {@link #validate(Map, boolean, int)} can tell a missing field from a zero. Unknown fields are
 * ignored, so fields can be added without a new format version.</p>
 *
 * @param format The kind of rows, always {@link #FORMAT}
 * @param formatVersion The version of the row format
 * @param producer The producer of the files, for the logs only
 * @param producedAt The epoch milliseconds used as {@code createdAt} and {@code updatedAt} where they are not retained
 * @param retainMetadata Whether the producer retained the metadata of the inputs; must be the one of the import step
 * @param rowCount The rows over all files
 * @param skippedDeleted The input features skipped as deleted
 * @param generatedIds The rows whose id the producer generated
 * @param invalidGeometries The geometries found invalid, optional, for the logs only
 * @param files One entry per data file, in any order; empty exactly if {@code rowCount} is 0
 */
@JsonInclude(NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
public record RowsManifest(String format, Integer formatVersion, String producer, Long producedAt, Boolean retainMetadata,
    Long rowCount, Long skippedDeleted, Long generatedIds, Long invalidGeometries, List<RowsFile> files) {

  public static final String FORMAT = "rows_jsonb";
  public static final String MANIFEST_NAME = "_manifest.json";
  public static final int MAX_MANIFEST_BYTES = 16 * 1024 * 1024;
  public static final int MAX_PRODUCER_LENGTH = 200;
  public static final long MAX_FILE_NO = (1L << 35) - 1;
  public static final long MAX_ROWS_PER_FILE = (1L << 24) - 1;
  //Strict about the types, so that a value which is not an integer, or a string for a number, is a parse error and not converted
  private static final ObjectMapper MAPPER = JsonMapper.builder()
      .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
      .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
      .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
      .build();

  /**
   * One data file of the manifest.
   *
   * @param name The object name relative to the input set, {@link #fileName(long)} of {@code fileNo}
   * @param fileNo The file number, which is part of the column {@code i} of each of its rows
   * @param rows The rows in the file
   * @param uncompressedBytes The size of the file in bytes, which is the size of its object, as the files are uncompressed
   */
  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record RowsFile(String name, Long fileNo, Long rows, Long uncompressedBytes) {}

  /**
   * @param json The content of the manifest object
   * @return The manifest
   * @throws IllegalArgumentException If the content is larger than {@link #MAX_MANIFEST_BYTES} or is not a JSON object of a manifest,
   *  with the reason; a parse error never leaves this method as an {@link IOException}
   */
  public static RowsManifest parse(byte[] json) {
    if (json.length > MAX_MANIFEST_BYTES)
      throw new IllegalArgumentException("The manifest has " + json.length + " bytes, more than the maximum of " + MAX_MANIFEST_BYTES
          + ".");
    RowsManifest manifest;
    try {
      manifest = MAPPER.readValue(json, RowsManifest.class);
    }
    catch (IOException e) {
      String reason = e instanceof JsonProcessingException jsonError ? jsonError.getOriginalMessage() : e.getMessage();
      throw new IllegalArgumentException("The manifest is not valid JSON of a manifest: " + reason, e);
    }
    if (manifest == null)
      throw new IllegalArgumentException("The manifest is not a JSON object.");
    return manifest;
  }

  public byte[] toJson() {
    try {
      return MAPPER.writeValueAsBytes(this);
    }
    catch (JsonProcessingException e) {
      throw new IllegalStateException("The manifest could not be serialized.", e);
    }
  }

  /**
   * @return The object name of the data file with the given number, e.g. {@code rows-00000000001.tsv} for 1
   */
  public static String fileName(long fileNo) {
    return "rows-" + String.format("%011d", fileNo) + ".tsv";
  }

  /**
   * Checks the manifest against the rules of the row format and against the objects of its input set.
   *
   * @param dataObjectSizes The sizes of the objects of the input set by their names relative to the set; an entry for
   *  {@link #MANIFEST_NAME} is ignored
   * @param stepRetainMetadata The {@code retainMetadata} of the import step
   * @param supportedFormatVersion The format version the import supports
   * @return One message per broken rule, naming the field or the object; empty if the manifest is valid
   */
  public List<String> validate(Map<String, Long> dataObjectSizes, boolean stepRetainMetadata, int supportedFormatVersion) {
    List<String> messages = new ArrayList<>();
    if (!FORMAT.equals(format))
      messages.add("format is " + describe(format) + ", expected \"" + FORMAT + "\".");
    if (formatVersion == null)
      messages.add("formatVersion is missing.");
    else if (formatVersion != supportedFormatVersion)
      messages.add("formatVersion " + formatVersion + " is not supported, the import supports " + supportedFormatVersion + ".");
    if (producer == null)
      messages.add("producer is missing.");
    else if (producer.length() > MAX_PRODUCER_LENGTH)
      messages.add("producer has " + producer.length() + " characters, more than " + MAX_PRODUCER_LENGTH + ".");
    if (producedAt == null)
      messages.add("producedAt is missing.");
    else if (producedAt <= 0)
      messages.add("producedAt is " + producedAt + ", must be greater than 0.");
    if (retainMetadata == null)
      messages.add("retainMetadata is missing.");
    else if (retainMetadata != stepRetainMetadata)
      messages.add("retainMetadata is " + retainMetadata + ", but the import step has " + stepRetainMetadata + ".");
    checkCount("rowCount", rowCount, true, messages);
    checkCount("skippedDeleted", skippedDeleted, true, messages);
    checkCount("generatedIds", generatedIds, true, messages);
    checkCount("invalidGeometries", invalidGeometries, false, messages);
    if (files == null) {
      messages.add("files is missing.");
      return messages;
    }

    if (rowCount != null && rowCount >= 0) {
      if (files.isEmpty() && rowCount > 0)
        messages.add("files is empty, but rowCount is " + rowCount + ".");
      else if (!files.isEmpty() && rowCount == 0)
        messages.add("files has " + files.size() + " entries, but rowCount is 0.");
      else if (files.stream().allMatch(file -> file != null && file.rows() != null)) {
        long rowSum = files.stream().mapToLong(RowsFile::rows).sum();
        if (rowSum != rowCount)
          messages.add("rowCount is " + rowCount + ", but the files have " + rowSum + " rows.");
      }
    }

    Set<Long> fileNos = new HashSet<>();
    Set<String> names = new HashSet<>();
    for (int index = 0; index < files.size(); index++)
      checkFile(index, files.get(index), dataObjectSizes, fileNos, names, messages);

    Set<String> objectNames = new TreeSet<>(dataObjectSizes.keySet());
    objectNames.remove(MANIFEST_NAME);
    for (String name : new TreeSet<>(names))
      if (!objectNames.contains(name))
        messages.add("The listed file " + name + " has no object.");
    for (String objectName : objectNames)
      if (!names.contains(objectName))
        messages.add("The object " + objectName + " is not listed in files.");
    return messages;
  }

  private static void checkFile(int index, RowsFile file, Map<String, Long> dataObjectSizes, Set<Long> fileNos, Set<String> names,
      List<String> messages) {
    if (file == null) {
      messages.add("files[" + index + "] is null.");
      return;
    }
    String entry = "files[" + index + "]" + (file.name() == null ? "" : " (" + file.name() + ")");
    if (file.fileNo() == null)
      messages.add(entry + ": fileNo is missing.");
    else if (file.fileNo() < 1 || file.fileNo() > MAX_FILE_NO)
      messages.add(entry + ": fileNo " + file.fileNo() + " is not between 1 and " + MAX_FILE_NO + ".");
    else if (!fileNos.add(file.fileNo()))
      messages.add(entry + ": fileNo " + file.fileNo() + " is listed more than once.");
    if (file.name() == null)
      messages.add(entry + ": name is missing.");
    else {
      if (!names.add(file.name()))
        messages.add(entry + ": name is listed more than once.");
      if (file.fileNo() != null && file.fileNo() >= 1 && file.fileNo() <= MAX_FILE_NO && !file.name().equals(fileName(file.fileNo())))
        messages.add(entry + ": name does not match fileNo " + file.fileNo() + ", expected " + fileName(file.fileNo()) + ".");
    }
    if (file.rows() == null)
      messages.add(entry + ": rows is missing.");
    else if (file.rows() < 1 || file.rows() > MAX_ROWS_PER_FILE)
      messages.add(entry + ": rows is " + file.rows() + ", must be between 1 and " + MAX_ROWS_PER_FILE + ".");
    if (file.uncompressedBytes() == null)
      messages.add(entry + ": uncompressedBytes is missing.");
    else if (file.uncompressedBytes() < 1)
      messages.add(entry + ": uncompressedBytes is " + file.uncompressedBytes() + ", must be at least 1.");
    else if (file.name() != null && dataObjectSizes.containsKey(file.name())
        && !file.uncompressedBytes().equals(dataObjectSizes.get(file.name())))
      messages.add(entry + ": uncompressedBytes is " + file.uncompressedBytes() + ", but the object has "
          + dataObjectSizes.get(file.name()) + " bytes.");
  }

  private static void checkCount(String field, Long value, boolean required, List<String> messages) {
    if (value == null) {
      if (required)
        messages.add(field + " is missing.");
    }
    else if (value < 0)
      messages.add(field + " is " + value + ", must not be negative.");
  }

  private static String describe(String value) {
    return value == null ? "missing" : "\"" + value + "\"";
  }
}

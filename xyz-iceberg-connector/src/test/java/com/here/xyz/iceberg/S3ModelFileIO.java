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

import java.net.URI;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;

/**
 * A FileIO for a local warehouse which reads the data files and delete files ({@code .parquet}, {@code .puffin}) through Iceberg's
 * {@link S3FileIO}, with a {@link RecordingS3Client} that serves them from the local files. The reads of the connector then take
 * the code path of S3, Iceberg's S3InputStream (an open-ended GET for each sequential read position, a bounded GET for each range
 * read, an aborted connection for each sequential stream closed before its end), and tests can count the GETs per file. The
 * table metadata and manifests are read from the local file system. Set it as {@code io-impl} of a catalog; the catalog property
 * {@value #LATENCY_PROPERTY} sets the wait of each GET in milliseconds.
 */
public class S3ModelFileIO implements FileIO {

  static final String LATENCY_PROPERTY = "s3-model.latency-ms";
  private static final String BUCKET = "s3-model";

  private final HadoopFileIO local = new HadoopFileIO(new Configuration());
  private RecordingS3Client client;
  private S3FileIO s3;

  public S3ModelFileIO() {}

  @Override
  public void initialize(Map<String, String> properties) {
    local.initialize(properties);
    RecordingS3Client recording = new RecordingS3Client(Long.parseLong(properties.getOrDefault(LATENCY_PROPERTY, "0")));
    client = recording;
    s3 = new S3FileIO(() -> recording);
    s3.initialize(Map.of());
  }

  /**
   * The client which recorded the GETs of the data files and delete files
   */
  RecordingS3Client client() {
    return client;
  }

  @Override
  public Map<String, String> properties() {
    return local.properties();
  }

  @Override
  public InputFile newInputFile(String path) {
    return objectFile(path) ? new ObjectFile(path, s3.newInputFile(s3Location(path))) : local.newInputFile(path);
  }

  @Override
  public InputFile newInputFile(String path, long length) {
    return objectFile(path) ? new ObjectFile(path, s3.newInputFile(s3Location(path), length)) : local.newInputFile(path, length);
  }

  @Override
  public OutputFile newOutputFile(String path) {
    return local.newOutputFile(path);
  }

  @Override
  public void deleteFile(String path) {
    local.deleteFile(path);
  }

  @Override
  public void close() {
    s3.close();
    local.close();
  }

  private static boolean objectFile(String path) {
    return path.endsWith(".parquet") || path.endsWith(".puffin");
  }

  private static String s3Location(String path) {
    return "s3://" + BUCKET + URI.create(path).getPath();
  }

  /**
   * An S3 input file which keeps the local location, so that the caches of the connector see the location of the table.
   */
  private record ObjectFile(String location, InputFile s3File) implements InputFile {
    @Override
    public long getLength() {
      return s3File.getLength();
    }

    @Override
    public SeekableInputStream newStream() {
      return s3File.newStream();
    }

    @Override
    public boolean exists() {
      return s3File.exists();
    }
  }
}

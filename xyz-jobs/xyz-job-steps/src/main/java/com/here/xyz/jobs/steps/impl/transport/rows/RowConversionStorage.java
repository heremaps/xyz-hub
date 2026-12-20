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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;

/**
 * The S3 calls of the row conversion, so that the worker and the coordinator can be tested without S3. Errors are the ones of the
 * AWS SDK v2: a missing object is an {@link software.amazon.awssdk.services.s3.model.S3Exception} with status 404.
 */
public interface RowConversionStorage {
  byte[] read(String bucket, String key) throws IOException;

  boolean exists(String bucket, String key);

  void write(String bucket, String key, byte[] content) throws IOException;

  /**
   * @return The content of the object from the specified offset to its end. Closing the stream before its end aborts the request.
   */
  InputStream readFrom(String bucket, String key, long offset) throws IOException;

  /**
   * @return A stream that writes the object as a multipart upload, see
   *  {@link com.here.xyz.util.service.aws.s3.S3MultipartOutputStream}
   */
  Upload upload(String bucket, String key, int partBytes, int partsInFlight);

  /**
   * @return The objects under the prefix, recursively
   */
  List<StoredObject> list(String bucket, String prefix);

  /**
   * @return The objects directly under the prefix and the prefixes of the next level, with "/" as delimiter
   */
  Listing listShallow(String bucket, String prefix);

  /**
   * Deletes all objects under the prefix and waits for it.
   */
  void deleteFolder(String bucket, String prefix);

  /**
   * @return The number of multipart uploads that were still open under the prefix and are aborted now
   */
  int abortMultipartUploads(String bucket, String prefix);

  /**
   * @param key The key of the object, relative to nothing, i.e., the full key in its bucket
   * @param lastModified The time of the last modification in epoch milliseconds
   */
  record StoredObject(String key, long size, String eTag, long lastModified) {}

  record Listing(List<StoredObject> objects, List<String> prefixes) {}

  /**
   * An object being written. {@link #close()} completes it; nothing is written if no byte was.
   */
  abstract class Upload extends OutputStream {
    /**
     * Drops the upload, no object is written. Idempotent.
     */
    public abstract void abort();

    /**
     * @return The ETag of the written object, null if none was written
     */
    public abstract String eTag();

    public abstract long bytesWritten();
  }
}

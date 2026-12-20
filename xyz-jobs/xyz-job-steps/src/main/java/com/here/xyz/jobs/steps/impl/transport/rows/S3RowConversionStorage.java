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

import com.here.xyz.util.service.aws.s3.S3Client;
import com.here.xyz.util.service.aws.s3.S3MultipartOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.function.Function;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

/**
 * The {@link RowConversionStorage} on S3.
 */
public class S3RowConversionStorage implements RowConversionStorage {
  private final Function<String, S3Client> clients;

  /**
   * @param clients The S3 client of a bucket
   */
  public S3RowConversionStorage(Function<String, S3Client> clients) {
    this.clients = clients;
  }

  @Override
  public byte[] read(String bucket, String key) throws IOException {
    return clients.apply(bucket).loadObjectContent(key);
  }

  @Override
  public boolean exists(String bucket, String key) {
    try {
      clients.apply(bucket).loadMetadata(key);
      return true;
    }
    catch (NoSuchKeyException e) {
      return false;
    }
    catch (S3Exception e) {
      if (e.statusCode() == 404)
        return false;
      throw e;
    }
  }

  @Override
  public void write(String bucket, String key, byte[] content) throws IOException {
    clients.apply(bucket).putObject(key, "application/json", content);
  }

  @Override
  public InputStream readFrom(String bucket, String key, long offset) {
    ResponseInputStream<?> response = clients.apply(bucket).streamObjectContent(key, offset, offset > 0 ? Long.MAX_VALUE - offset : -1);
    return new FilterInputStream(response) {
      private boolean ended;

      @Override
      public int read() throws IOException {
        int b = super.read();
        ended |= b < 0;
        return b;
      }

      @Override
      public int read(byte[] b, int off, int len) throws IOException {
        int n = super.read(b, off, len);
        ended |= n < 0;
        return n;
      }

      @Override
      public void close() throws IOException {
        //Closing a response that was not read to its end would read the rest of the object
        if (ended)
          super.close();
        else
          S3Client.abortS3Streaming(response);
      }
    };
  }

  @Override
  public List<StoredObject> list(String bucket, String prefix) {
    return clients.apply(bucket).listObjectDetails(prefix).stream().map(S3RowConversionStorage::stored).toList();
  }

  @Override
  public Listing listShallow(String bucket, String prefix) {
    S3Client.FolderListing listing = clients.apply(bucket).listFolder(prefix, "/");
    return new Listing(listing.objects().stream().map(S3RowConversionStorage::stored).toList(), listing.prefixes());
  }

  @Override
  public void deleteFolder(String bucket, String prefix) {
    clients.apply(bucket).deleteFolder(prefix).join();
  }

  @Override
  public int abortMultipartUploads(String bucket, String prefix) {
    return clients.apply(bucket).abortMultipartUploads(prefix);
  }

  private static StoredObject stored(S3Object object) {
    return new StoredObject(object.key(), object.size(), object.eTag(), object.lastModified() == null ? 0
        : object.lastModified().toEpochMilli());
  }

  @Override
  public Upload upload(String bucket, String key, int partBytes, int partsInFlight) {
    S3MultipartOutputStream stream = clients.apply(bucket).multipartOutputStream(key, partBytes, partsInFlight);
    return new Upload() {
      @Override
      public void write(int b) throws IOException {
        stream.write(b);
      }

      @Override
      public void write(byte[] b, int off, int len) throws IOException {
        stream.write(b, off, len);
      }

      @Override
      public void close() throws IOException {
        stream.close();
      }

      @Override
      public void abort() {
        stream.abort();
      }

      @Override
      public String eTag() {
        return stream.getETag();
      }

      @Override
      public long bytesWritten() {
        return stream.getBytesWritten();
      }
    };
  }
}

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

package com.here.xyz.jobs.steps.inputs;

import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.util.S3Client;
import com.here.xyz.util.pagination.Page;
import com.here.xyz.util.service.aws.s3.S3ObjectSummary;
import com.here.xyz.util.service.aws.s3.S3Uri;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import software.amazon.awssdk.services.s3.model.S3Exception;

public class InputsFromS3 extends Input<InputsFromS3> {
  private String bucket;
  private String prefix;

  public String getPrefix() {
    return prefix;
  }

  public void setPrefix(String prefix) {
    if (prefix.startsWith("/"))
      prefix = prefix.substring(1);
    this.prefix = prefix;
  }

  public InputsFromS3 withPrefix(String prefix) {
    setPrefix(prefix);
    return this;
  }

  public String getBucket() {
    return bucket;
  }

  public void setBucket(String bucket) {
    this.bucket = bucket;
  }

  public InputsFromS3 withBucket(String bucket) {
    setBucket(bucket);
    return this;
  }

  public void dereference(String forJob, String setName) {
    checkLocation();
    //First load the inputs from the (foreign) bucket
    List<Input> inputs = mapAccessDenied(() -> loadInputsInParallel(getBucket(), getPrefix()));
    inputs.forEach(input -> input.setS3Bucket(getBucket()));
    //Store the metadata for the job that accesses the bucket
    storeMetadata(forJob, inputs, null, new S3Uri(getBucket(), getPrefix()), setName);
  }

  /**
   * Lists at most one object below the prefix to check whether the service may list the bucket at all and whether the prefix contains
   * any input. In contrast to {@link #dereference(String, String)}, this takes a single S3 request, independent of the number of objects.
   *
   * @throws IncompleteLocationException if the bucket or the prefix is missing
   * @throws ReservedBucketException if the bucket is one the service uses itself
   * @throws BucketAccessDeniedException if the bucket policy does not grant the service the access
   * @throws NoInputsFoundException if there is no object with content below the prefix
   */
  public void checkAccessAndPresence() {
    checkLocation();
    Page<S3ObjectSummary> firstObject = mapAccessDenied(() -> S3Client.getInstance(getBucket()).scanFolder(getPrefix(), null, 1));
    //Empty objects (e.g., the marker of a folder created in the S3 console) are no inputs, see Input#loadAndTransformAllInputs
    if (firstObject.getNextPageToken() == null && firstObject.getItems().stream().allMatch(S3ObjectSummary::isEmpty))
      throw new NoInputsFoundException(new S3Uri(getBucket(), getPrefix()));
  }

  /**
   * Checks that the location may be listed on behalf of the job's owner. The service lists the bucket with its own credentials, so a
   * bucket the service uses itself would expose the files of all jobs, and an empty prefix would list the whole bucket.
   *
   * @throws IncompleteLocationException if the bucket or the prefix is missing
   * @throws ReservedBucketException if the bucket is one the service uses itself
   */
  public void checkLocation() {
    if (getBucket() == null || getBucket().isBlank() || getPrefix() == null || getPrefix().isBlank())
      throw new IncompleteLocationException();
    if (reservedBuckets().contains(getBucket()))
      throw new ReservedBucketException(getBucket());
  }

  private static Set<String> reservedBuckets() {
    if (Config.instance == null)
      return Set.of();
    return Stream.of(Config.instance.JOBS_S3_BUCKET, Config.instance.REFERENCES_BUCKET)
        .filter(bucket -> bucket != null && !bucket.isBlank())
        .collect(Collectors.toSet());
  }

  private <R> R mapAccessDenied(Supplier<R> bucketAccess) {
    try {
      return bucketAccess.get();
    }
    catch (S3Exception e) {
      if (e.statusCode() == 403)
        throw new BucketAccessDeniedException(new S3Uri(getBucket(), getPrefix()), e);
      throw e;
    }
  }

  /**
   * Thrown if the bucket or the prefix of the inputs is missing.
   */
  public static class IncompleteLocationException extends RuntimeException {
    public IncompleteLocationException() {
      super("Inputs from S3 need a bucket and a non-empty prefix.");
    }
  }

  /**
   * Thrown if the provided bucket is one the service uses itself, e.g. for the inputs and outputs of all jobs.
   */
  public static class ReservedBucketException extends RuntimeException {
    public ReservedBucketException(String bucket) {
      super("The bucket \"" + bucket + "\" is reserved for the service and can not be used for inputs.");
    }
  }

  /**
   * Thrown if the service is not allowed to access the provided bucket, e.g. because its bucket policy does not grant the access.
   */
  public static class BucketAccessDeniedException extends RuntimeException {
    public BucketAccessDeniedException(S3Uri s3Uri, S3Exception cause) {
      super("Access to \"" + s3Uri + "\" was denied: " + cause.getMessage(), cause);
    }
  }

  /**
   * Thrown if there is no object with content below the provided prefix, so the job would never get any inputs from it.
   */
  public static class NoInputsFoundException extends RuntimeException {
    public final S3Uri s3Uri;

    public NoInputsFoundException(S3Uri s3Uri) {
      super("No input files were found at \"" + s3Uri + "\".");
      this.s3Uri = s3Uri;
    }
  }
}

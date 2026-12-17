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

package com.here.xyz.jobs.steps.execution;

import com.amazonaws.AmazonServiceException;
import com.amazonaws.retry.RetryUtils;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.here.xyz.jobs.steps.JobCompiler.TransientCompilationError;
import com.here.xyz.util.web.XyzWebClient.ErrorResponseException;
import com.here.xyz.util.web.XyzWebClient.WebClientException;
import java.io.EOFException;
import java.io.IOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.net.http.HttpTimeoutException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import software.amazon.awssdk.core.exception.SdkServiceException;

/**
 * Recognizes errors that are expected to go away, so that the replan of a job right before its first start is repeated later
 * instead of failing the job.
 */
final class TransientErrors {

  private TransientErrors() {}

  /**
   * @param t The error to be checked, including its causes
   * @return true, if the error or one of its causes is transient: a {@link TransientCompilationError}, an HTTP 429 or 5xx response of
   *  the Hub, a request to the Hub that failed without a response (e.g., because the connection was closed), a timeout, a socket error,
   *  or a throttling or 5xx error of AWS
   */
  static boolean isTransient(Throwable t) {
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable current = t; current != null && visited.add(current); current = current.getCause())
      if (isTransientItself(current))
        return true;
    return false;
  }

  private static boolean isTransientItself(Throwable t) {
    if (t instanceof TransientCompilationError)
      return true;
    if (t instanceof ErrorResponseException e)
      return e.getStatusCode() == 429 || e.getStatusCode() >= 500;
    //The JDK HTTP client reports a connection that was closed without a response as a plain IOException, but a response that could
    //not be parsed is not expected to go away
    if (t instanceof WebClientException && t.getCause() instanceof IOException && !(t.getCause() instanceof JsonProcessingException))
      return true;
    if (t instanceof TimeoutException || t instanceof SocketTimeoutException || t instanceof HttpTimeoutException
        || t instanceof SocketException || t instanceof UnknownHostException || t instanceof EOFException)
      return true;
    if (t instanceof AmazonServiceException e)
      return RetryUtils.isThrottlingException(e) || e.getStatusCode() >= 500;
    if (t instanceof SdkServiceException e)
      return e.isThrottlingException() || e.statusCode() >= 500;
    return false;
  }
}

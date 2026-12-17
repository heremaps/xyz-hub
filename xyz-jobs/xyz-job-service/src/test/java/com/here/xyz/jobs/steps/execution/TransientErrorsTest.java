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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.amazonaws.AmazonServiceException;
import com.fasterxml.jackson.core.JsonParseException;
import com.here.xyz.jobs.steps.JobCompiler.CompilationError;
import com.here.xyz.jobs.steps.JobCompiler.TransientCompilationError;
import com.here.xyz.util.web.XyzWebClient.ErrorResponseException;
import com.here.xyz.util.web.XyzWebClient.WebClientException;
import java.io.EOFException;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.http.HttpClient.Version;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import javax.net.ssl.SSLSession;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.exception.SdkServiceException;

public class TransientErrorsTest {

  @Test
  public void transientErrors() {
    assertTrue(TransientErrors.isTransient(new TransientCompilationError("The platform API answered with 503.")));
    assertTrue(TransientErrors.isTransient(errorResponse(503)));
    assertTrue(TransientErrors.isTransient(errorResponse(429)));
    assertTrue(TransientErrors.isTransient(new CompilationError("Unable to pin the version ref", errorResponse(503))));
    assertTrue(TransientErrors.isTransient(new CompilationError("Unable to pin the version ref", errorResponse(429))));
    assertTrue(TransientErrors.isTransient(new WebClientException("Error sending the request", new SocketTimeoutException())));
    assertTrue(TransientErrors.isTransient(new TimeoutException()));
    //How the JDK HTTP client reports a connection that was closed without a response
    IOException closedConnection = new IOException("HTTP/1.1 header parser received no bytes",
        new IOException("HTTP/1.1 header parser received no bytes", new EOFException("EOF reached while reading")));
    assertTrue(TransientErrors.isTransient(new WebClientException("Error sending the request or receiving the response",
        closedConnection)));
    assertTrue(TransientErrors.isTransient(new CompilationError("Unable to pin the version ref",
        new WebClientException("Error sending the request or receiving the response", new IOException("Connection reset")))));
    assertTrue(TransientErrors.isTransient(new IllegalStateException("Unable to prepare the step", closedConnection)));
    AmazonServiceException throttling = new AmazonServiceException("Rate exceeded");
    throttling.setErrorCode("ThrottlingException");
    assertTrue(TransientErrors.isTransient(throttling));
    assertTrue(TransientErrors.isTransient(SdkServiceException.builder().statusCode(500).build()));
  }

  @Test
  public void otherErrors() {
    assertFalse(TransientErrors.isTransient(new CompilationError("The layer does not exist.")));
    assertFalse(TransientErrors.isTransient(errorResponse(404)));
    assertFalse(TransientErrors.isTransient(new CompilationError("Unable to pin the version ref", errorResponse(404))));
    assertFalse(TransientErrors.isTransient(new IllegalStateException("Unexpected state")));
    assertFalse(TransientErrors.isTransient(new WebClientException("Error parsing the response",
        new JsonParseException(null, "Unexpected character"))));
    assertFalse(TransientErrors.isTransient(new IOException("No space left on device")));
  }

  @Test
  public void causeCyclesEnd() {
    RuntimeException first = new RuntimeException("first");
    RuntimeException second = new RuntimeException("second", first);
    first.initCause(second);
    assertFalse(TransientErrors.isTransient(first));
  }

  private static ErrorResponseException errorResponse(int statusCode) {
    return new ErrorResponseException(new TestResponse(statusCode));
  }

  /**
   * The parts of a response that {@link ErrorResponseException} reads: the status code and the body.
   */
  private record TestResponse(int statusCode) implements HttpResponse<byte[]> {
    @Override
    public HttpRequest request() {
      return null;
    }

    @Override
    public Optional<HttpResponse<byte[]>> previousResponse() {
      return Optional.empty();
    }

    @Override
    public HttpHeaders headers() {
      return HttpHeaders.of(Map.of(), (name, value) -> true);
    }

    @Override
    public byte[] body() {
      return "{}".getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public Optional<SSLSession> sslSession() {
      return Optional.empty();
    }

    @Override
    public URI uri() {
      return URI.create("http://localhost/hub");
    }

    @Override
    public Version version() {
      return Version.HTTP_1_1;
    }
  }
}

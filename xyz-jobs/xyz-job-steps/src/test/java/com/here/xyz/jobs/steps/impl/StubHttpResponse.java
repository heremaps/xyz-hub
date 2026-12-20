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

package com.here.xyz.jobs.steps.impl;

import com.here.xyz.util.web.XyzWebClient.ErrorResponseException;
import java.net.URI;
import java.net.http.HttpClient.Version;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;
import java.util.Optional;
import javax.net.ssl.SSLSession;

/**
 * An error response of the Hub with the given status code, for unit tests of the error handling of the steps.
 */
public record StubHttpResponse(int statusCode) implements HttpResponse<byte[]> {

  public static ErrorResponseException errorResponse(int statusCode) {
    return new ErrorResponseException(new StubHttpResponse(statusCode));
  }

  @Override
  public HttpRequest request() {
    return HttpRequest.newBuilder(URI.create("http://localhost")).build();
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
    return ("{\"type\":\"ErrorResponse\",\"error\":\"Exception\",\"errorMessage\":\"status " + statusCode + "\"}").getBytes();
  }

  @Override
  public Optional<SSLSession> sslSession() {
    return Optional.empty();
  }

  @Override
  public URI uri() {
    return URI.create("http://localhost");
  }

  @Override
  public Version version() {
    return Version.HTTP_1_1;
  }
}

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

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.apache.iceberg.aws.AwsClientFactory;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.SeekableInputStream;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.http.ExecutableHttpRequest;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.HttpExecuteResponse;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.utils.http.SdkHttpUtils;

/**
 * AWS clients for {@link SnapStartPriming} which never open a connection: their HTTP client answers Glue {@code GetTable} from
 * {@link #TABLES} and S3 {@code GetObject} and {@code HeadObject} from {@link #objects}, in this JVM. They run the SDK's request
 * pipeline (marshalling, signing with dummy credentials, unmarshalling) and Iceberg's Glue catalog and S3FileIO, so that their
 * classes are loaded and their code is compiled before the snapshot, without calling AWS.
 */
public final class PrimingAws {

  /**
   * The metadata locations of the tables which Glue {@code GetTable} returns, by {@code <database>.<table>}
   */
  static final Map<String, String> TABLES = new ConcurrentHashMap<>();
  /**
   * Returns the bytes of an object by its {@code s3://bucket/key} location, or null. Default: the files of {@link InMemoryFileIO}.
   */
  static volatile Function<String, byte[]> objects = PrimingAws::inMemoryObject;
  static final AtomicInteger GLUE_REQUESTS = new AtomicInteger();
  static final AtomicInteger S3_REQUESTS = new AtomicInteger();

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final Region REGION = Region.EU_WEST_1;
  private static final StaticCredentialsProvider CREDENTIALS = StaticCredentialsProvider.create(
      AwsBasicCredentials.create("snapstart-priming", "snapstart-priming"));
  private static final SdkHttpClient HTTP_CLIENT = new LocalHttpClient();

  private PrimingAws() {}

  /**
   * The {@code client.factory} of the priming catalogs: Glue and S3 clients with the local HTTP client.
   */
  public static final class ClientFactory implements AwsClientFactory {

    public ClientFactory() {}

    @Override
    public void initialize(Map<String, String> properties) {}

    @Override
    public S3Client s3() {
      return S3Client.builder().httpClient(HTTP_CLIENT).region(REGION).credentialsProvider(CREDENTIALS).forcePathStyle(true).build();
    }

    @Override
    public GlueClient glue() {
      return GlueClient.builder().httpClient(HTTP_CLIENT).region(REGION).credentialsProvider(CREDENTIALS).build();
    }

    @Override
    public S3AsyncClient s3Async() {
      throw new UnsupportedOperationException("Not used by the Iceberg connector");
    }

    @Override
    public KmsClient kms() {
      throw new UnsupportedOperationException("Not used by the Iceberg connector");
    }

    @Override
    public DynamoDbClient dynamo() {
      throw new UnsupportedOperationException("Not used by the Iceberg connector");
    }
  }

  private static byte[] inMemoryObject(String location) {
    InMemoryFileIO io = new InMemoryFileIO();
    if (!io.fileExists(location))
      return null;
    try (SeekableInputStream stream = io.newInputFile(location).newStream()) {
      return stream.readAllBytes();
    }
    catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static final class LocalHttpClient implements SdkHttpClient {

    @Override
    public ExecutableHttpRequest prepareRequest(HttpExecuteRequest request) {
      return new ExecutableHttpRequest() {
        @Override
        public HttpExecuteResponse call() throws IOException {
          return respond(request);
        }

        @Override
        public void abort() {}
      };
    }

    @Override
    public void close() {}

    private static HttpExecuteResponse respond(HttpExecuteRequest request) throws IOException {
      SdkHttpRequest http = request.httpRequest();
      if (http.host().startsWith("glue."))
        return glue(request);
      if (http.host().startsWith("s3."))
        return s3(http);
      return response(404, "text/plain", "Unknown host".getBytes(UTF_8), Map.of());
    }

    private static HttpExecuteResponse glue(HttpExecuteRequest request) throws IOException {
      GLUE_REQUESTS.incrementAndGet();
      String target = request.httpRequest().firstMatchingHeader("X-Amz-Target").orElse("");
      JsonNode body;
      try (InputStream in = request.contentStreamProvider().orElseThrow().newStream()) {
        body = MAPPER.readTree(in);
      }
      String database = body.path("DatabaseName").asText(), name = body.path("Name").asText();
      String location = TABLES.get(database + "." + name);
      ObjectNode json = MAPPER.createObjectNode();
      if (!target.endsWith(".GetTable") || location == null) {
        json.put("__type", "EntityNotFoundException").put("Message", "No priming table " + database + "." + name + " for " + target);
        return response(400, "application/x-amz-json-1.1", MAPPER.writeValueAsBytes(json), Map.of());
      }
      ObjectNode table = json.putObject("Table");
      table.put("Name", name).put("DatabaseName", database).put("TableType", "EXTERNAL_TABLE");
      table.putObject("Parameters").put("table_type", "ICEBERG").put("metadata_location", location);
      return response(200, "application/x-amz-json-1.1", MAPPER.writeValueAsBytes(json), Map.of());
    }

    /**
     * Path-style requests: {@code /<bucket>/<key>}
     */
    private static HttpExecuteResponse s3(SdkHttpRequest http) {
      S3_REQUESTS.incrementAndGet();
      byte[] object = objects.apply("s3:/" + SdkHttpUtils.urlDecode(http.encodedPath()));
      if (object == null)
        return response(404, "application/xml", "<Error><Code>NoSuchKey</Code><Message>No priming object</Message></Error>"
            .getBytes(UTF_8), Map.of());
      if (http.method() == SdkHttpMethod.HEAD)
        return response(200, "application/octet-stream", null, Map.of("Content-Length", String.valueOf(object.length)));
      String range = http.firstMatchingHeader("Range").orElse(null);
      if (range == null)
        return response(200, "application/octet-stream", object, Map.of());
      String spec = range.substring("bytes=".length());
      int dash = spec.indexOf('-');
      long start, end;
      if (dash == 0) {
        start = Math.max(0, object.length - Long.parseLong(spec.substring(1)));
        end = object.length;
      }
      else {
        start = Long.parseLong(spec.substring(0, dash));
        end = dash == spec.length() - 1 ? object.length : Math.min(object.length, Long.parseLong(spec.substring(dash + 1)) + 1);
      }
      return response(206, "application/octet-stream", Arrays.copyOfRange(object, (int) start, (int) end),
          Map.of("Content-Range", "bytes " + start + "-" + (end - 1) + "/" + object.length));
    }

    private static HttpExecuteResponse response(int status, String contentType, byte[] body, Map<String, String> headers) {
      SdkHttpResponse.Builder response = SdkHttpResponse.builder().statusCode(status).putHeader("Content-Type", contentType);
      if (body != null)
        response.putHeader("Content-Length", String.valueOf(body.length));
      headers.forEach(response::putHeader);
      HttpExecuteResponse.Builder execute = HttpExecuteResponse.builder().response(response.build());
      if (body != null)
        execute.responseBody(AbortableInputStream.create(new ByteArrayInputStream(body)));
      return execute.build();
    }
  }
}

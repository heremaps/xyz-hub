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

package com.here.xyz.hub.rest;

import static com.here.xyz.util.service.BaseHttpServerVerticle.HeaderValues.APPLICATION_JSON;
import static io.netty.handler.codec.http.HttpResponseStatus.CREATED;
import static io.netty.handler.codec.http.HttpResponseStatus.FORBIDDEN;
import static io.netty.handler.codec.http.HttpResponseStatus.NOT_FOUND;
import static io.netty.handler.codec.http.HttpResponseStatus.NO_CONTENT;
import static io.netty.handler.codec.http.HttpResponseStatus.OK;
import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.equalTo;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class DeleteSpaceApiIT extends TestSpaceWithFeature {

  private static String spaceName;

  @Before
  public void setup() {
    spaceName = createSpaceWithRandomId();
  }

  @After
  public void tearDown() {
    remove(spaceName);
  }

  @Test
  public void deleteSpace() {
    given()
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .when()
        .delete("/spaces/" + spaceName)
        .then()
        .statusCode(NO_CONTENT.code());
  }

  @Test
  public void deleteSpaceWithResponse() {
    given()
        .accept(APPLICATION_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .when()
        .delete("/spaces/" + spaceName)
        .then()
        .statusCode(OK.code())
        .body("id", equalTo(spaceName));
  }

  @Test
  public void deleteSpaceNonExisting() {
    remove(spaceName);
    given()
        .accept(APPLICATION_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .when()
        .delete("/spaces/" + spaceName)
        .then()
        .statusCode(NOT_FOUND.code());
  }

  /**
   * Tests whether the underlying data storage actually was cleaned up during the previous deletion.
   */
  @Test
  public void createSpaceWithSameName() {
    addFeatures( spaceName );
    remove( spaceName );
    createSpaceWithId(spaceName);
    countFeatures(spaceName,0);
  }

  @Test
  public void truncateSpace() {  //TODO: move to /features test
    addFeatures( spaceName );

    given()
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .when()
        .delete("/spaces/" + spaceName + "/features?eraseContent=true")
        .then()
        .statusCode(NO_CONTENT.code());

    countFeatures(spaceName,0);

  }

  @Test
  public void truncateSpaceOfAnotherOwner() {
    addFeatures(spaceName);

    //ACCESS_OWNER_2 may delete features only of the spaces of owner 2
    given()
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_2))
        .when()
        .delete("/spaces/" + spaceName + "/features?eraseContent=true")
        .then()
        .statusCode(FORBIDDEN.code());

    countFeatures(spaceName, 252);
  }

  @Test
  public void truncateSpaceWithoutRights() {
    addFeatures(spaceName);

    given()
        .headers(getAuthHeaders(AuthProfile.NO_ACCESS))
        .when()
        .delete("/spaces/" + spaceName + "/features?eraseContent=true")
        .then()
        .statusCode(FORBIDDEN.code());

    countFeatures(spaceName, 252);
  }

  @Test
  public void truncateSpaceWithFeatureRightsOnly() {
    addFeatures(spaceName);

    //ACCESS_OWNER_1_WITH_FEATURES_ONLY has the right to delete the features of owner 1, but no right to manage spaces
    given()
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_WITH_FEATURES_ONLY))
        .when()
        .delete("/spaces/" + spaceName + "/features?eraseContent=true")
        .then()
        .statusCode(NO_CONTENT.code());

    countFeatures(spaceName, 0);
  }

  @Test
  public void deletingSpaceWithReference_shouldExpireReference() {
    String referenceId = createReferenceForEntity(spaceName);

    try {
      given()
          .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
          .when()
          .delete("/spaces/" + spaceName)
          .then()
          .statusCode(NO_CONTENT.code());

      given()
          .accept(APPLICATION_JSON)
          .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
          .when()
          .get("/references/" + referenceId)
          .then()
          .statusCode(NOT_FOUND.code());
    } finally {
      deleteReference(referenceId);
    }
  }

  private static String createReferenceForEntity(String entityId) {
    String payload = """
      {
        "entityId": "%s",
        "isPatch": false,
        "endVersion": 1,
        "objectType": "features",
        "contentType": "application/geo+json-seq",
        "location": "s3://bucket/space-delete-it",
        "sourceSystem": "IML",
        "targetSystem": "S3"
      }
      """.formatted(entityId);

    return given()
        .accept(APPLICATION_JSON)
        .contentType(APPLICATION_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .body(payload)
        .post("/references")
        .then()
        .statusCode(CREATED.code())
        .extract()
        .path("id");
  }

  private static void deleteReference(String referenceId) {
    given()
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .when()
        .delete("/references/" + referenceId);
  }

}

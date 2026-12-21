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

import static com.here.xyz.util.service.BaseHttpServerVerticle.HeaderValues.APPLICATION_VND_HERE_FEATURE_MODIFICATION_LIST;
import static com.here.xyz.util.service.BaseHttpServerVerticle.HeaderValues.APPLICATION_GEO_JSON;
import static io.netty.handler.codec.http.HttpResponseStatus.BAD_REQUEST;
import static io.netty.handler.codec.http.HttpResponseStatus.FORBIDDEN;
import static io.netty.handler.codec.http.HttpResponseStatus.NOT_FOUND;
import static io.netty.handler.codec.http.HttpResponseStatus.OK;
import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.here.xyz.XyzSerializable;
import com.here.xyz.models.geojson.coordinates.LineStringCoordinates;
import com.here.xyz.models.geojson.coordinates.PointCoordinates;
import com.here.xyz.models.geojson.coordinates.Position;
import com.here.xyz.models.geojson.implementation.Feature;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.geojson.implementation.LineString;
import com.here.xyz.models.geojson.implementation.Point;
import io.restassured.RestAssured;
import io.restassured.config.EncoderConfig;
import io.restassured.http.ContentType;
import io.restassured.response.ValidatableResponse;
import io.restassured.specification.RequestSpecification;
import java.util.Map;
import java.util.UUID;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import java.util.List;
import org.junit.runners.MethodSorters;

@FixMethodOrder(MethodSorters.NAME_ASCENDING)
@Category(RestTests.class)
public class UpdateFeatureApiIT extends TestSpaceWithFeature {
  //The name of the stored feature Q2838923
  private static final String STORED_NAME = "Estadio Universidad San Marcos";

  @BeforeClass
  public static void setupClass() {
    remove();
  }

  @Before
  public void setup() {
    remove();
    createSpace();
    addFeatures();
  }

  @After
  public void tearDown() {
    remove();
  }

  @Test
  public void postFeatureWithNumberId() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(content("/xyz/hub/featureWithNumberId.json"))
        .when()
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features")
        .then()
        .statusCode(OK.code())
        .body("features[0].id", equalTo("1234"));
  }

  @Test
  public void postFeatureWithRelocationClient() throws JsonProcessingException {
    String content = content("/xyz/hub/featureWithNumberId.json");
    ObjectMapper mapper = new ObjectMapper();
    JsonNode root = mapper.readTree(content);
    ArrayNode originalFeatures = (ArrayNode) root.get("features");
    JsonNode featureTemplate = originalFeatures.get(0);

    ArrayNode features = mapper.createArrayNode();

    for (int i = 0; i < 20_000; i++) {
      ObjectNode newFeature = featureTemplate.deepCopy();

      newFeature.put("id", UUID.randomUUID().toString());

      features.add(newFeature);
    }

    ((ObjectNode) root).set("features", features);

    String largeCollection = mapper.writeValueAsString(root);
    assertTrue(largeCollection.length() > 6_291_456);

    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(largeCollection)
        .when()
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features")
        .then()
        .statusCode(OK.code());

    given()
        .accept(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .when()
        .get(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/iterate?limit=50000")
        .then()
        .statusCode(OK.code())
        .body("features.size()", greaterThan(20_000));
  }

  @Test
  public void postFeatureWithWrongType() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(content("/xyz/hub/wrongType.json"))
        .when()
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features")
        .then()
        .statusCode(BAD_REQUEST.code());
  }

  @Test
  public void updateFeatureById_put() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(content("/xyz/hub/updateFeature.json"))
        .when()
        .put(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/Q2838923?addTags=baseball&removeTags=soccer")
        .then()
        .statusCode(OK.code())
        .body("id", equalTo("Q2838923"))
        .body("properties.name", equalTo("Estadio Universidad San Marcos Updated"))
        .body("properties.occupant", equalTo("National University of San Marcos Updated"))
        .body("properties.sport", equalTo("association baseball"))
        .body("properties.capacity", equalTo(67470))
        .body("properties.'@ns:com:here:xyz'.tags", hasItems("stadium", "baseball"));
  }


  @Test
  public void updateNonExistingFeatureById_put() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(content("/xyz/hub/updateFeature.json"))
        .when()
        .put(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/Q2838924?addTags=baseball&removeTags=soccer")
        .then()
        .statusCode(OK.code())
        .body("id", equalTo("Q2838924"))
        .body("properties.name", equalTo("Estadio Universidad San Marcos Updated"))
        .body("properties.occupant", equalTo("National University of San Marcos Updated"))
        .body("properties.sport", equalTo("association baseball"))
        .body("properties.capacity", equalTo(67470))
        .body("properties.'@ns:com:here:xyz'.tags", hasItems("stadium", "baseball"));
  }

  @Test
  public void updateNonExistingFeatureByIdWithPrefix_put() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(content("/xyz/hub/updateFeature.json"))
        .when()
        .put(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/Q2838924?addTags=baseball&removeTags=soccer&prefixId=foo:")
        .then()
        .statusCode(OK.code())
        .body("id", equalTo("foo:Q2838924"))
        .body("properties.name", equalTo("Estadio Universidad San Marcos Updated"))
        .body("properties.occupant", equalTo("National University of San Marcos Updated"))
        .body("properties.sport", equalTo("association baseball"))
        .body("properties.capacity", equalTo(67470))
        .body("properties.'@ns:com:here:xyz'.tags", hasItems("stadium", "baseball"));
  }

  @Test
  public void updateNonExistingSpace_put() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(content("/xyz/hub/updateFeature.json"))
        .when()
        .put(getSpacesPath() + "/x-psql-dummy/features/Q2838925")
        .then()
        .statusCode(NOT_FOUND.code());
  }

  @Test
  public void updateFeatureById_post() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(content("/xyz/hub/updateFeatureById.json"))
        .when()
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features?addTags=baseball&removeTags=soccer")
        .then()
        .statusCode(OK.code())
        .body("features[0].id", equalTo("Q271454"))
        .body("features[0].properties.name", equalTo("Estadio Universidad San Marcos Updated"))
        .body("features[0].properties.occupant", equalTo("National University of San Marcos Updated"))
        .body("features[0].properties.sport", equalTo("association baseball"))
        .body("features[0].properties.capacity", equalTo(67470))
        .body("features[0].properties.'@ns:com:here:xyz'.tags", hasItems("stadium", "baseball"));
  }

  @Test
  public void updateFeatureByIdWithPrefix_post() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(content("/xyz/hub/updateFeatureById.json"))
        .when()
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features?addTags=baseball&removeTags=soccer&prefixId=foo:")
        .then()
        .statusCode(OK.code())
        .body("features[0].id", equalTo("foo:Q271454"))
        .body("features[0].properties.name", equalTo("Estadio Universidad San Marcos Updated"))
        .body("features[0].properties.occupant", equalTo("National University of San Marcos Updated"))
        .body("features[0].properties.sport", equalTo("association baseball"))
        .body("features[0].properties.capacity", equalTo(67470))
        .body("features[0].properties.'@ns:com:here:xyz'.tags", hasItems("stadium", "baseball"));
  }

  @Test
  public void updateNonExistingSpace_post() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(content("/xyz/hub/createFeatureById.json"))
        .when()
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features?addTags=baseball&removeTags=soccer")
        .then()
        .statusCode(OK.code())
        .body("features[0].id", equalTo("Q271455"))
        .body("features[0].properties.name", equalTo("Estadio Universidad San Marcos Updated"))
        .body("features[0].properties.occupant", equalTo("National University of San Marcos Updated"))
        .body("features[0].properties.sport", equalTo("association baseball"))
        .body("features[0].properties.capacity", equalTo(67470))
        .body("features[0].properties.'@ns:com:here:xyz'.tags", hasItems("stadium", "baseball"));
  }

  @Test
  public void updateFeatureById_put_WithAccessAll() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .body(content("/xyz/hub/updateFeature.json"))
        .when()
        .patch(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/Q2838923?addTags=baseball&removeTags=soccer")
        .then()
        .statusCode(OK.code());
  }

  @Test
  public void updateFeatureById_patch_WithAllAccess() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .body(content("/xyz/hub/patchFeature.json"))
        .when()
        .patch(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/Q2838923?addTags=baseball&removeTags=soccer")
        .then()
        .statusCode(OK.code());
  }

  @Test
  public void updateFeatureById_post_WithAllAccess() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .body(content("/xyz/hub/updateFeatureById.json"))
        .when()
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features?addTags=baseball&removeTags=soccer")
        .then()
        .statusCode(OK.code());
  }

  @Test
  public void updateFeaturesWithEmptyFeatureCollection() {
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(content("/xyz/hub/emptyFeatureCollection.json"))
        .when()
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features?addTags=baseball")
        .then()
        .statusCode(OK.code())
        .body("features.size()", equalTo(0));
  }

  @Test
  public void updateTheGeometryTypeWithPost() {
    Feature point = Feature.createEmptyFeature()
        .withId("A001")
        .withGeometry(new Point().withCoordinates(new PointCoordinates(0, 1)));
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .body(point.serialize())
        .when()
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features")
        .then()
        .statusCode(OK.code());

    LineStringCoordinates coordinates = new LineStringCoordinates();
    coordinates.add(new Position(0, 0));
    coordinates.add(new Position(0, 1));

    Feature line = Feature.createEmptyFeature()
        .withId("B001")
        .withGeometry(new LineString().withCoordinates(coordinates));

    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .body(line.serialize())
        .when()
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features")
        .then()
        .statusCode(OK.code());
  }

  @Test
  public void updateTheGeometryTypeWithPut() {
    Feature point = Feature.createEmptyFeature()
        .withId("C001")
        .withGeometry(new Point().withCoordinates(new PointCoordinates(0, 1)));
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .body(point.serialize())
        .when()
        .put(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/C001")
        .then()
        .statusCode(OK.code());

    LineStringCoordinates coordinates = new LineStringCoordinates();
    coordinates.add(new Position(0, 0));
    coordinates.add(new Position(0, 1));

    Feature line = Feature.createEmptyFeature()
        .withId("C001")
        .withGeometry(new LineString().withCoordinates(coordinates));

    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .body(line.serialize())
        .when()
        .put(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/C001")
        .then()
        .statusCode(OK.code())
        .body("geometry.type", equalTo("LineString"));
  }

  @Test
  public void validateFeature() {
    String featureId = "Q2838923";
    validateFeatureProperties(given()
        .urlEncodingEnabled(false)
        .accept(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .when()
        .get(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features?id=" + featureId)
        .then()
        .statusCode(OK.code()), featureId);
  }

  @Test
  public void postFeatureWithVersionWithoutConflictDetection() throws Exception {
    FeatureCollection featureCollection = XyzSerializable.deserialize(content("/xyz/hub/updateFeatureById.json"));
    featureCollection.getFeatures().get(0).getProperties().getXyzNamespace().setVersion(5);

    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(featureCollection.serialize())
        .when()
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features")
        .then()
        .statusCode(OK.code());
  }

  @Test
  public void patchFeatureWithVersionWithoutConflictDetection() throws Exception {
    Feature feature = XyzSerializable.deserialize(content("/xyz/hub/updateFeature.json"));
    feature.getProperties().getXyzNamespace().setVersion(5);

    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(feature.serialize())
        .when()
        .patch(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/Q2838923")
        .then()
        .statusCode(OK.code());
  }

  @Test
  public void updateFeatureById_putNonModified() {
    String featureCollectionPrefix = "features[0].";
    String xyzNsPath = "properties.'@ns:com:here:xyz'";
    String createdAtPath = xyzNsPath + ".createdAt";
    String updatedAtPath = xyzNsPath + ".updatedAt";

    Map xyzNs = storeNonModified()
        .body(featureCollectionPrefix + createdAtPath, notNullValue())
        .body(featureCollectionPrefix + updatedAtPath, notNullValue())
        .extract()
        .path(featureCollectionPrefix + xyzNsPath);

    checkNonModified(xyzNs, xyzNsPath);

    storeNonModified()
        .body(featureCollectionPrefix + createdAtPath, notNullValue())
        .body(featureCollectionPrefix + updatedAtPath, notNullValue());

    checkNonModified(xyzNs, xyzNsPath);
  }

  private ValidatableResponse storeNonModified() {
    return given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .body(content("/xyz/hub/updateFeatureNonModified.json"))
        .when()
        .put(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features")
        .then()
        .statusCode(OK.code());
  }

  @Test
  public void patchFeatureWithInvalidGeometry() {
    //The 400 names the feature, but contains none of the stored properties that the patch was merged with
    patchWithInvalidGeometry(AuthProfile.ACCESS_OWNER_1_ADMIN, "Q2838923")
        .statusCode(BAD_REQUEST.code())
        .body(containsString("Q2838923"))
        .body(not(containsString(STORED_NAME)));
  }

  @Test
  public void patchFeatureOfAnotherOwnerWithInvalidGeometry() {
    //ACCESS_OWNER_2 has feature rights only on the spaces of owner 2
    patchWithInvalidGeometry(AuthProfile.ACCESS_OWNER_2, "Q2838923")
        .statusCode(FORBIDDEN.code())
        .body(not(containsString(STORED_NAME)));
  }

  @Test
  public void patchMissingFeatureOfAnotherOwner() {
    //The same answer as for an existing feature, so a token without rights can't tell whether a feature exists
    patchWithInvalidGeometry(AuthProfile.ACCESS_OWNER_2, "doesNotExist")
        .statusCode(FORBIDDEN.code());
  }

  @Test
  public void patchFeatureWithoutRights() {
    patchWithInvalidGeometry(AuthProfile.NO_ACCESS, "Q2838923")
        .statusCode(FORBIDDEN.code())
        .body(not(containsString(STORED_NAME)));
  }

  @Test
  public void patchFeatureWithFeatureRightsOnly() {
    //ACCESS_OWNER_1_WITH_FEATURES_ONLY has the feature rights of owner 1, but no right to manage spaces
    given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_WITH_FEATURES_ONLY))
        .body("{\"type\": \"Feature\", \"properties\": {\"patched\": true}}")
        .when()
        .patch(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/Q2838923")
        .then()
        .statusCode(OK.code())
        .body("properties.patched", equalTo(true))
        .body("properties.name", equalTo(STORED_NAME));
  }

  @Test
  public void writesWithoutRightsAreForbiddenWhetherOrNotTheFeatureExists() {
    //PUT, POST and DELETE get the same 403 for an existing and a missing feature, without any stored content
    for (String featureId : List.of("Q2838923", "doesNotExist")) {
      String feature = "{\"type\": \"Feature\", \"id\": \"" + featureId + "\", \"properties\": {\"x\": 1}}";
      for (ValidatableResponse response : List.of(
          write(AuthProfile.NO_ACCESS, feature).put(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/" + featureId).then(),
          write(AuthProfile.NO_ACCESS, "{\"type\": \"FeatureCollection\", \"features\": [" + feature + "]}")
              .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features").then(),
          write(AuthProfile.NO_ACCESS, null).delete(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/" + featureId).then(),
          write(AuthProfile.ACCESS_OWNER_2, null).delete(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/" + featureId).then()))
        response.statusCode(FORBIDDEN.code()).body(not(containsString(STORED_NAME)));
    }
  }

  @Test
  public void writesNeedARightTheirStrategiesAllow() {
    //ACCESS_OWNER_1_READ_FEATURES_ONLY may read the space, but neither update nor delete: PATCH and DELETE of a missing
    //feature get 403 before anything is loaded, not 404
    for (String featureId : List.of("Q2838923", "doesNotExist")) {
      patchWithInvalidGeometry(AuthProfile.ACCESS_OWNER_1_READ_FEATURES_ONLY, featureId)
          .statusCode(FORBIDDEN.code())
          .body(not(containsString(STORED_NAME)));
      write(AuthProfile.ACCESS_OWNER_1_READ_FEATURES_ONLY, null)
          .delete(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/" + featureId)
          .then()
          .statusCode(FORBIDDEN.code());
    }
    //Reading still works
    given()
        .accept(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_READ_FEATURES_ONLY))
        .when()
        .get(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/Q2838923")
        .then()
        .statusCode(OK.code())
        .body("properties.name", equalTo(STORED_NAME));
  }

  @Test
  public void readOnlyTokenCantDeleteNextToARetain() {
    //A retain of a feature the token may read next to a delete: before, only readFeatures was required for the whole request
    modificationList(AuthProfile.ACCESS_OWNER_1_READ_FEATURES_ONLY,
        modification("Q2838923", "ERROR", "RETAIN"), modification("Q4201688", "ERROR", "DELETE"))
        .statusCode(FORBIDDEN.code());
    assertFeatureExists("Q4201688");
  }

  @Test
  public void readOnlyTokenCantCreateWithRetainAndCreateParameters() {
    //A FeatureCollection with e=retain&ne=create mixes READ (existing feature) and CREATE (new one)
    write(AuthProfile.ACCESS_OWNER_1_READ_FEATURES_ONLY, "{\"type\": \"FeatureCollection\", \"features\": ["
        + "{\"type\": \"Feature\", \"id\": \"Q2838923\", \"properties\": {}},"
        + "{\"type\": \"Feature\", \"id\": \"createdByReader\", \"properties\": {}}]}")
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features?e=retain&ne=create")
        .then()
        .statusCode(FORBIDDEN.code());
    assertFeatureMissing("createdByReader");
  }

  @Test
  public void createOnlyTokenCantUpdateNextToACreate() {
    //A create of a new feature next to an upsert of an existing one: before, only createFeatures was required
    modificationList(AuthProfile.ACCESS_OWNER_1_CREATE_FEATURES_ONLY,
        modification("createdByCreator", "CREATE", "PATCH"),
        "{\"type\": \"FeatureModification\", \"onFeatureNotExists\": \"CREATE\", \"onFeatureExists\": \"PATCH\","
            + " \"featureData\": {\"type\": \"FeatureCollection\", \"features\": [{\"type\": \"Feature\", \"id\": \"Q2838923\","
            + " \"properties\": {\"name\": \"overwritten\"}}]}}")
        .statusCode(FORBIDDEN.code());
    readFeature("Q2838923").statusCode(OK.code()).body("properties.name", equalTo(STORED_NAME));
    assertFeatureMissing("createdByCreator");
  }

  @Test
  public void createOnlyTokenCantDeleteNextToACreate() {
    modificationList(AuthProfile.ACCESS_OWNER_1_CREATE_FEATURES_ONLY,
        modification("createdByCreator", "CREATE", "PATCH"), modification("Q4201688", "CREATE", "DELETE"))
        .statusCode(FORBIDDEN.code());
    assertFeatureExists("Q4201688");
    assertFeatureMissing("createdByCreator");
  }

  @Test
  public void createOnlyTokenStillCreates() {
    modificationList(AuthProfile.ACCESS_OWNER_1_CREATE_FEATURES_ONLY, modification("createdByCreator", "CREATE", "ERROR"))
        .statusCode(OK.code());
    assertFeatureExists("createdByCreator");
  }

  private static String modification(String featureId, String ifNotExists, String ifExists) {
    return "{\"type\": \"FeatureModification\", \"onFeatureNotExists\": \"" + ifNotExists + "\", \"onFeatureExists\": \""
        + ifExists + "\", \"featureData\": {\"type\": \"FeatureCollection\", \"features\": [{\"type\": \"Feature\", \"id\": \""
        + featureId + "\", \"properties\": {}}]}}";
  }

  private ValidatableResponse modificationList(AuthProfile profile, String... modifications) {
    return given()
        //REST Assured doesn't know how to encode the vendor content type of a FeatureModificationList otherwise
        .config(RestAssured.config().encoderConfig(EncoderConfig.encoderConfig()
            .encodeContentTypeAs(APPLICATION_VND_HERE_FEATURE_MODIFICATION_LIST, ContentType.JSON)))
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_VND_HERE_FEATURE_MODIFICATION_LIST)
        .headers(getAuthHeaders(profile))
        .body("{\"type\": \"FeatureModificationList\", \"modifications\": [" + String.join(",", modifications) + "]}")
        .when()
        .post(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features")
        .then();
  }

  private ValidatableResponse readFeature(String featureId) {
    return given()
        .accept(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_OWNER_1_ADMIN))
        .when()
        .get(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/" + featureId)
        .then();
  }

  private void assertFeatureExists(String featureId) {
    readFeature(featureId).statusCode(OK.code());
  }

  private void assertFeatureMissing(String featureId) {
    readFeature(featureId).statusCode(NOT_FOUND.code());
  }

  private RequestSpecification write(AuthProfile profile, String body) {
    RequestSpecification request = given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(profile));
    return (body == null ? request : request.body(body)).when();
  }

  private ValidatableResponse patchWithInvalidGeometry(AuthProfile profile, String featureId) {
    return given()
        .accept(APPLICATION_GEO_JSON)
        .contentType(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(profile))
        .body("{\"type\": \"Feature\", \"geometry\": {\"type\": \"GeometryCollection\", \"geometries\": []}}")
        .when()
        .patch(getSpacesPath() + "/" + DEFAULT_SPACE_ID + "/features/" + featureId)
        .then();
  }

  private ValidatableResponse checkNonModified(Map expectedXyzNs, String xyzNsPath) {
    long createdAt = (long) expectedXyzNs.get("createdAt");
    long updatedAt = (long) expectedXyzNs.get("updatedAt");

    return getFeature(getSpaceId(), "A")
        .body(xyzNsPath + ".createdAt", equalTo(createdAt))
        .body(xyzNsPath + ".updatedAt", equalTo(updatedAt))
        .body(xyzNsPath + ".version", equalTo(2));
  }
}

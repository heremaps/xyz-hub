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

package com.here.xyz.hub.auth;

import static com.here.xyz.hub.auth.XyzHubActionMatrix.DELETE_FEATURES;
import static com.here.xyz.hub.auth.XyzHubActionMatrix.UPDATE_FEATURES;
import static com.here.xyz.util.service.BaseHttpServerVerticle.getJWT;
import static io.netty.handler.codec.http.HttpResponseStatus.FORBIDDEN;

import com.here.xyz.events.GetFeaturesByBBoxEvent;
import com.here.xyz.events.GetFeaturesByGeometryEvent;
import com.here.xyz.hub.connectors.models.Space;
import com.here.xyz.hub.rest.FeatureApi;
import com.here.xyz.hub.task.FeatureTask;
import com.here.xyz.hub.task.FeatureTask.ConditionalOperation;
import com.here.xyz.hub.task.FeatureTask.GeometryQuery;
import com.here.xyz.hub.task.ModifyOp;
import com.here.xyz.hub.task.TaskPipeline.Callback;
import com.here.xyz.models.hub.jwt.ActionMatrix;
import com.here.xyz.models.hub.jwt.AttributeMap;
import com.here.xyz.util.service.HttpException;
import com.here.xyz.util.service.logging.LogUtil;
import io.vertx.ext.web.RoutingContext;
import com.here.xyz.models.hub.FeatureModificationList.IfExists;
import com.here.xyz.models.hub.FeatureModificationList.IfNotExists;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class FeatureAuthorization extends Authorization {
  private static final Logger logger = LogManager.getLogger();

  @SuppressWarnings("unchecked")
  public static <X extends FeatureTask> void authorize(X task, Callback<X> callback) {
    if (task instanceof ConditionalOperation) {
      authorizeConditionalOp((ConditionalOperation) task, (Callback<ConditionalOperation>) callback);
    } else {
      authorizeReadQuery(task, callback);
    }
  }

  public static void authorizeWrite(RoutingContext context, Space space, boolean isDelete) throws HttpException {
    if(getJWT(context).skipAuth)
      return;

    final ActionMatrix tokenRights = getXyzHubMatrix(getJWT(context));
    final XyzHubActionMatrix requestRights = new XyzHubActionMatrix();

    //CREATE & UPDATE == WRITE
    if (!isDelete && !requestRights.containsKey(UPDATE_FEATURES))
      requestRights.updateFeatures(XyzHubAttributeMap.forValues(space.getOwner(), space.getId(), space.getPackages()));
    //DELETE
    else if (isDelete && !requestRights.containsKey(DELETE_FEATURES))
      requestRights.deleteFeatures(XyzHubAttributeMap.forValues(space.getOwner(), space.getId(), space.getPackages()));

    evaluateRights(LogUtil.getMarker(context), requestRights, tokenRights);
  }

  /**
   * Authorizes a query operation.
   */
  private static <X extends FeatureTask> void authorizeReadQuery(X task, Callback<X> callback) {

    //Check if anonymous token is being used
    if (task.getJwt().anonymous) {
      callback.exception(new HttpException(FORBIDDEN, "Accessing features isn't possible with an anonymous token."));
      return;
    }

    // Skip authorization if the space is shared or the service is running without authorization.
    if (task.space.isShared() || task.getJwt().skipAuth) {
      callback.call(task);
      return;
    }

    final XyzHubActionMatrix requestRights = new XyzHubActionMatrix();
    requestRights.readFeatures(XyzHubAttributeMap.forValues(task.space.getOwner(), task.space.getId(), task.space.getPackages()));

    if (task.getEvent() instanceof GetFeaturesByBBoxEvent) {
      String clusteringType = ((GetFeaturesByBBoxEvent) task.getEvent()).getClusteringType();
      if (clusteringType != null) {
        requestRights.useCapabilities(new AttributeMap().withValue("id", clusteringType + "Clustering"));
      }
    }
    else if(task.getEvent() instanceof GetFeaturesByGeometryEvent) {
      if(((GeometryQuery)task).refSpaceId != null)
        requestRights.readFeatures(XyzHubAttributeMap.forValues( ((GeometryQuery)task).refSpace.getOwner(), ((GeometryQuery)task).refSpaceId , ((GeometryQuery)task).refSpace.getPackages()));
    }


    evaluateRights(requestRights, getXyzHubMatrix(task.getJwt()), task, callback);
  }

  /**
   * Authorizes a conditional operation.
   */
  private static void authorizeConditionalOp(ConditionalOperation task, Callback<ConditionalOperation> callback) {
    if (task.getJwt().skipAuth) {
      callback.call(task);
      return;
    }

    final ActionMatrix tokenRights = getXyzHubMatrix(getJWT(task.context));
    final XyzHubActionMatrix requestRights = conditionalOpRights(task.space, task.modifyOp, FeatureApi.eraseContent(task.context));

    evaluateRights(requestRights, tokenRights, task, callback);
  }

  /**
   * Rejects a conditional operation before any feature of its space is loaded if the token has no feature right on the space.
   * The full check ({@link #authorize}) needs the loaded features to know which entries create, update or delete, so it runs
   * after loading. Until then, the responses (404 for a missing feature, 409 for a version conflict, 400 for an invalid
   * input) depend on the stored features, which a caller without rights on the space must not learn.
   */
  public static void authorizeFeatureAccess(ConditionalOperation task, Callback<ConditionalOperation> callback) {
    if (task.getJwt().skipAuth || task.space.isShared()) {
      callback.call(task);
      return;
    }

    if (hasAnyFeatureRight(task.space, getXyzHubMatrix(getJWT(task.context)))) {
      callback.call(task);
      return;
    }

    logger.warn(task.getMarker(), "The token has no feature rights on space {}", task.space.getId());
    callback.exception(new HttpException(FORBIDDEN, "Insufficient rights. The token has no feature rights on the space."));
  }

  /**
   * Rejects a conditional operation before its features are loaded if the token can't perform any of the actions that the
   * strategies of an entry allow: updateFeatures for PATCH, MERGE or REPLACE, deleteFeatures for DELETE and createFeatures
   * for CREATE, or readFeatures if an entry only retains or fails. An erase needs deleteFeatures. Otherwise, a token with
   * some feature right on the space could learn from the responses (404 or 409) whether a feature exists and its version.
   * The full check ({@link #authorize}) still runs after loading and decides on what each entry actually does.
   */
  public static void authorizeStrategies(ConditionalOperation task, Callback<ConditionalOperation> callback) {
    if (task.getJwt().skipAuth || task.space.isShared()) {
      callback.call(task);
      return;
    }

    if (strategiesAllowed(task.space, task.modifyOp, FeatureApi.eraseContent(task.context),
        getXyzHubMatrix(getJWT(task.context)))) {
      callback.call(task);
      return;
    }

    logger.warn(task.getMarker(), "The token has none of the feature rights the request needs on space {}", task.space.getId());
    callback.exception(new HttpException(FORBIDDEN, "Insufficient rights. The token has none of the feature rights the request needs on the space."));
  }

  /**
   * Whether the token may perform at least one of the actions that the strategies of each entry allow.
   *
   * @param space The space
   * @param modifyOp The operation with the entries and their strategies
   * @param eraseContent Whether the request erases the content of the space
   * @param tokenRights The rights of the token
   * @return true if every entry, and an erase, is covered by a right of the token
   */
  static boolean strategiesAllowed(Space space, ModifyOp<?, ?> modifyOp, boolean eraseContent, ActionMatrix tokenRights) {
    if (tokenRights == null)
      return false;
    final XyzHubAttributeMap spaceAttributes = XyzHubAttributeMap.forValues(space.getOwner(), space.getId(), space.getPackages());
    if (eraseContent && !tokenRights.matches(new XyzHubActionMatrix().deleteFeatures(spaceAttributes)))
      return false;
    if (modifyOp == null)
      return true;
    for (ModifyOp.Entry<?> entry : modifyOp.entries) {
      List<XyzHubActionMatrix> allowed = new ArrayList<>();
      if (entry.ifExists == IfExists.PATCH || entry.ifExists == IfExists.MERGE || entry.ifExists == IfExists.REPLACE)
        allowed.add(new XyzHubActionMatrix().updateFeatures(spaceAttributes));
      else if (entry.ifExists == IfExists.DELETE)
        allowed.add(new XyzHubActionMatrix().deleteFeatures(spaceAttributes));
      if (entry.ifNotExists == IfNotExists.CREATE)
        allowed.add(new XyzHubActionMatrix().createFeatures(spaceAttributes));
      //An entry that only retains or fails still tells whether the feature exists
      if (allowed.isEmpty())
        allowed.add(new XyzHubActionMatrix().readFeatures(spaceAttributes));
      if (allowed.stream().noneMatch(tokenRights::matches))
        return false;
    }
    return true;
  }

  /**
   * Whether the token has at least one of the rights to read, create, update or delete the features of the space.
   *
   * @param space The space
   * @param tokenRights The rights of the token
   * @return true if at least one of the feature rights matches the space
   */
  static boolean hasAnyFeatureRight(Space space, ActionMatrix tokenRights) {
    if (tokenRights == null)
      return false;
    final XyzHubAttributeMap spaceAttributes = XyzHubAttributeMap.forValues(space.getOwner(), space.getId(), space.getPackages());
    return Stream.<XyzHubActionMatrix>of(
            new XyzHubActionMatrix().readFeatures(spaceAttributes),
            new XyzHubActionMatrix().createFeatures(spaceAttributes),
            new XyzHubActionMatrix().updateFeatures(spaceAttributes),
            new XyzHubActionMatrix().deleteFeatures(spaceAttributes))
        .anyMatch(tokenRights::matches);
  }

  /**
   * Builds the rights that a conditional operation requires on its space.
   * A request with eraseContent removes all features of the space but has no entries, so the rights derived from the entries
   * would be empty. It requires the right to delete the features of the space instead.
   *
   * @param space The space of the operation
   * @param modifyOp The operation with the entries of the request
   * @param eraseContent Whether the request erases the whole content of the space
   * @return The required rights
   */
  static XyzHubActionMatrix conditionalOpRights(Space space, ModifyOp<?, ?> modifyOp, boolean eraseContent) {
    final XyzHubActionMatrix requestRights = new XyzHubActionMatrix();
    final XyzHubAttributeMap spaceAttributes = XyzHubAttributeMap.forValues(space.getOwner(), space.getId(), space.getPackages());

    //READ
    if (!requestRights.containsKey(XyzHubActionMatrix.READ_FEATURES) && modifyOp.isRead())
      requestRights.readFeatures(spaceAttributes);
    //CREATE
    else if (!requestRights.containsKey(XyzHubActionMatrix.CREATE_FEATURES) && modifyOp.isCreate())
      requestRights.createFeatures(spaceAttributes);
    //UPDATE
    else if (!requestRights.containsKey(UPDATE_FEATURES) && modifyOp.isUpdate())
      requestRights.updateFeatures(spaceAttributes);
    //DELETE
    else if (!requestRights.containsKey(DELETE_FEATURES) && modifyOp.isDelete())
      requestRights.deleteFeatures(spaceAttributes);

    //ERASE CONTENT
    if (eraseContent && !requestRights.containsKey(DELETE_FEATURES))
      requestRights.deleteFeatures(spaceAttributes);

    return requestRights;
  }
}

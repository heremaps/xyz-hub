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

import com.here.xyz.events.ContextAwareEvent;
import com.here.xyz.events.ContextAwareEvent.SpaceContext;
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
import java.util.ArrayList;
import java.util.List;

public class FeatureAuthorization extends Authorization {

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
   * Authorizes reading the spaces that the given composite space extends, for a write that loads features in the given context.
   * The space's extension must be resolved (see FeatureHandler#resolveExtendedSpaces).
   */
  public static void authorizeReadingExtendedSpaces(RoutingContext context, Space space, SpaceContext spaceContext)
      throws HttpException {
    if (getJWT(context).skipAuth)
      return;
    final XyzHubActionMatrix requestRights = extendedSpacesReadRights(space, spaceContext);
    if (!requestRights.isEmpty())
      evaluateRights(LogUtil.getMarker(context), requestRights, getXyzHubMatrix(getJWT(context)));
  }

  /**
   * The rights to read the spaces that the given composite space extends, both levels, in the given context.
   * The EXTENSION context only touches the composite space's own features and needs none.
   */
  static XyzHubActionMatrix extendedSpacesReadRights(Space space, SpaceContext spaceContext) {
    final XyzHubActionMatrix requestRights = new XyzHubActionMatrix();
    if (spaceContext == SpaceContext.EXTENSION)
      return requestRights;
    final List<com.here.xyz.models.hub.Space> extendedSpaces = new ArrayList<>();
    com.here.xyz.models.hub.Space current = space;
    while (current.getExtension() != null) {
      com.here.xyz.models.hub.Space extended = current.getExtension().resolvedSpace;
      //Not resolved: deny rather than skip the check
      if (extended == null)
        throw new IllegalStateException("The extended space " + current.getExtension().getSpaceId() + " isn't resolved");
      extendedSpaces.add(extended);
      current = extended;
    }
    requireReadingExtendedSpaces(requestRights, extendedSpaces);
    return requestRights;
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

    //Skip authorization if the service is running without authorization
    if (task.getJwt().skipAuth) {
      callback.call(task);
      return;
    }

    //A shared space may be read by everyone, but sharing a composite space doesn't share the spaces it extends
    if (task.space.isShared()) {
      final XyzHubActionMatrix requestRights = new XyzHubActionMatrix();
      if (readsExtendedSpaces(task))
        requireReadingExtendedSpaces(requestRights, task.extendedSpaces);
      if (requestRights.isEmpty())
        callback.call(task);
      else
        evaluateRights(requestRights, getXyzHubMatrix(task.getJwt()), task, callback);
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

    if (readsExtendedSpaces(task))
      requireReadingExtendedSpaces(requestRights, task.extendedSpaces);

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
    //The features a write loads in the DEFAULT context (and returns, e.g. a patched feature) can come from the extended spaces
    if (readsExtendedSpaces(task))
      requireReadingExtendedSpaces(requestRights, task.extendedSpaces);

    evaluateRights(requestRights, tokenRights, task, callback);
  }

  /**
   * Whether the task reads features of the spaces its space extends: in any context but EXTENSION, which only reads the features of
   * the composite space itself. With context SUPER, the task's space already is the extended space (see
   * FeatureTaskHandler#switchToSuperSpace), and the extended spaces are the ones that space extends.
   */
  static boolean readsExtendedSpaces(FeatureTask<?, ?> task) {
    if (task.extendedSpaces == null || task.extendedSpaces.isEmpty())
      return false;
    return !(task.getEvent() instanceof ContextAwareEvent<?> event && event.getContext() == SpaceContext.EXTENSION);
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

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

package com.here.xyz.hub.config;

import static io.netty.handler.codec.http.HttpResponseStatus.NOT_FOUND;
import static org.apache.logging.log4j.Level.ERROR;
import static org.apache.logging.log4j.Level.INFO;

import com.google.common.util.concurrent.Monitor;
import com.here.xyz.events.PropertiesQuery;
import com.here.xyz.hub.connectors.models.Space;
import com.here.xyz.hub.rest.admin.messages.RelayedMessage;
import com.here.xyz.util.di.ImplementationProvider;
import com.here.xyz.util.service.Core;
import com.here.xyz.util.service.HttpException;
import com.here.xyz.util.service.Initializable;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import net.jodah.expiringmap.ExpirationPolicy;
import net.jodah.expiringmap.ExpiringMap;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.Marker;


public abstract class SpaceConfigClient implements Initializable {

  private static final Logger logger = LogManager.getLogger();

  public static final ExpiringMap<String, Space> cache = ExpiringMap.builder()
      .expirationPolicy(ExpirationPolicy.CREATED)
      .expiration(3, TimeUnit.MINUTES)
      .build();

  private static final Map<String, ConcurrentLinkedQueue<Promise<Space>>> pendingGetCalls = new ConcurrentHashMap<>();
  private static final Map<String, Monitor> getSpaceLocks = new ConcurrentHashMap<>();
  private SpaceSelectionCondition emptySpaceCondition = new SpaceSelectionCondition();

  //Property keys for PropertyQuery
  public static final String CONTENT_UPDATED_AT = "contentUpdatedAt";
  public static final String UPDATED_AT = "updatedAt";

  public static SpaceConfigClient getInstance() {
    return Provider.provideInstance();
  }

  public static abstract class Provider implements ImplementationProvider {
    private static SpaceConfigClient client;
    public Provider() {}
    protected abstract SpaceConfigClient getInstance();
    private static SpaceConfigClient provideInstance() {
      if(client == null)
        client = ImplementationProvider.loadProvider(Provider.class).getInstance();
      return client;
    }
  }

  public Future<Space> get(Marker marker, String spaceId) {
    Space cached = cache.get(spaceId);
    if (cached != null) {
      logger.info(marker, "space[{}]: Loaded space with title \"{}\" from cache", spaceId, cached.getTitle());
      return Future.succeededFuture(cached);
    }

    /*
    In case we get the query for a space of which a previous request is already in flight we wait for its response and call the callback
    then. This is a performance optimization for highly parallel requests coming from the user at once.
     */
    getSpaceLocks.putIfAbsent(spaceId, new Monitor());
    Promise<Space> p = Promise.promise();
    try {
      getSpaceLocks.get(spaceId).enter();
      boolean isFirstRequest = pendingGetCalls.putIfAbsent(spaceId, new ConcurrentLinkedQueue<>()) == null;
      pendingGetCalls.get(spaceId).add(p);
      if (!isFirstRequest) {
        return p.future();
      }
    }
    finally {
      getSpaceLocks.get(spaceId).leave();
    }

    getSpace(marker, spaceId).onComplete(ar -> {
      ConcurrentLinkedQueue<Promise<Space>> handlersToCall;
      try {
        getSpaceLocks.get(spaceId).enter();
        handlersToCall = pendingGetCalls.remove(spaceId);
      }
      finally {
        getSpaceLocks.get(spaceId).leave();
      }
      if (ar.succeeded()) {
        Space space = ar.result();
        if (space != null) {
          cache.put(spaceId, space);
          logger.info(marker, "space[{}]: Loaded space with title: \"{}\"", spaceId, space.getTitle());
        } else {
          logger.info(marker, "space[{}]: Space with this ID was not found", spaceId);
        }
        cache.put(spaceId, space);
        handlersToCall.forEach(h -> h.complete(ar.result()));
      }
      else {
        logger.error(marker, "space[{}]: Failed to load the space, reason: {}", spaceId, ar.cause());
        handlersToCall.forEach(h -> h.fail(ar.cause()));
      }
    });

    return p.future();
  }

  public Future<Void> store(Marker marker, Space space) {
    if (space.getId() == null)
      space.setId(RandomStringUtils.randomAlphanumeric(10));
    return storeSpace(marker, space)
        .onSuccess(v -> {
          invalidateCache(space.getId());
          logger.info(marker, "space[{}]: Stored successfully with title: \"{}\"", space.getId(), space.getTitle());
        })
        .onFailure(t -> logger.error(marker, "space[{}]: Failed storing the space", space.getId(), t));
  }

  public Future<Space> delete(Marker marker, String spaceId) {
    return deleteSpace(marker, spaceId)
        .onSuccess(space -> {
          invalidateCache(spaceId);
          logger.info(marker, "space[{}]: Deleted space", spaceId);
        })
        .onFailure(t -> {
          Level logLevel = t instanceof HttpException httpException && httpException.status == NOT_FOUND ? INFO : ERROR;
          logger.log(logLevel, marker, "space[{}]: Failed deleting the space", spaceId, t);
      });
  }

  /**
   * Removes {@code storage.params.lazyTable} from the stored configuration of a space, if {@code storage.id} equals the
   * connector ID and the table name matches: {@code tableName} equals {@code storage.params.tableName}, or, for
   * {@code tableName == null}, the space has {@code storage.params} without a {@code tableName} (a legacy space).
   * The operation is conditional and touches no other attribute of the space, also not {@code updatedAt}.
   *
   * @param marker The log marker
   * @param spaceId The ID of the space
   * @param connectorId The storage ID the space must have
   * @param tableName The physical table name the space must have, or {@code null} for a legacy space
   * @param source Who asked for the clear, for the log line ({@code connector-report} or {@code admin-api})
   * @return {@link ClearResult#REMOVED} if the flag was removed now, {@link ClearResult#ABSENT} if the conditions hold but
   *     the flag was absent already, {@link ClearResult#CONDITION_FAILED} if the space does not exist or the conditions do
   *     not hold
   */
  public Future<ClearResult> clearLazyTable(Marker marker, String spaceId, String connectorId, String tableName, String source) {
    long start = Core.currentTimeMillis();
    String table = tableName == null ? "legacy" : tableName;
    Future<ClearResult> result;
    try {
      result = clearLazyTableFlag(marker, spaceId, connectorId, tableName);
    }
    catch (Exception e) {
      result = Future.failedFuture(e);
    }
    return result
        .onSuccess(clearResult -> {
          if (clearResult == ClearResult.REMOVED)
            invalidateCache(spaceId);
          else if (clearResult == ClearResult.ABSENT)
            //The request that removed the flag has broadcast the invalidation already
            cache.remove(spaceId);
          logger.info(marker, "lazyTable clear space={} connector={} table={} source={} result={} ms={}", spaceId, connectorId,
              table, source, clearResult, Core.currentTimeMillis() - start);
        })
        .onFailure(t -> logger.warn(marker, "lazyTable clear space={} connector={} table={} source={} result=FAILED ms={}: {}",
            spaceId, connectorId, table, source, Core.currentTimeMillis() - start, t.getMessage(), t));
  }

  /**
   * Sets {@code active} of a stored space to false in one conditional operation of the store. The operation touches no other
   * attribute of the space, also not {@code updatedAt}, and never creates a space, e.g. an extension that was deleted in parallel
   * to the deletion of its base.
   * <p>
   * Keeping {@code updatedAt} is not a change: the full store that this replaces also kept it, because it stored the loaded
   * configuration with only {@code active} changed. {@code updatedAt} is set only when a space is created or modified through
   * the Space API (see {@code SpaceTaskHandler}), and the deactivation of an extension is a side effect of deleting its base,
   * not a modification of the extension.
   *
   * @param marker The log marker
   * @param spaceId The ID of the space
   * @return true if the space was deactivated, false if it does not exist (anymore)
   */
  public Future<Boolean> deactivate(Marker marker, String spaceId) {
    return deactivateSpace(marker, spaceId)
        .onSuccess(deactivated -> {
          if (deactivated) {
            invalidateCache(spaceId);
            logger.info(marker, "space[{}]: Deactivated", spaceId);
          }
          else
            logger.info(marker, "space[{}]: Not deactivated, the space does not exist (anymore)", spaceId);
        })
        .onFailure(t -> logger.error(marker, "space[{}]: Failed deactivating the space", spaceId, t));
  }

  public Future<List<Space>> getSelected(Marker marker, SpaceAuthorizationCondition authorizedCondition,
      SpaceSelectionCondition selectedCondition, PropertiesQuery propsQuery) {
    return getSelectedSpaces(marker, authorizedCondition, selectedCondition, propsQuery)
        .onSuccess(spaces -> {
          spaces.forEach(s -> cache.put(s.getId(), s));
          logger.info(marker, "Loaded spaces by condition");
        })
        .onFailure(t -> logger.error(marker, "Failed to load spaces by condition", t));
  }

  public Future<List<Space>> getSpacesForOwner(Marker marker, String ownerId) {
    SpaceSelectionCondition selectedCondition = new SpaceSelectionCondition();
    selectedCondition.ownerIds = Collections.singleton(ownerId);
    selectedCondition.shared = false;
    return getSelected(marker, emptySpaceCondition, selectedCondition, null);
  }

  protected abstract Future<Space> getSpace(Marker marker, String spaceId);

  protected abstract Future<Void> storeSpace(Marker marker, Space space);

  protected abstract Future<Space> deleteSpace(Marker marker, String spaceId);

  protected abstract Future<List<Space>> getSelectedSpaces(Marker marker, SpaceAuthorizationCondition authorizedCondition,
      SpaceSelectionCondition selectedCondition, PropertiesQuery propsQuery);

  public abstract Future<List<Space>> getSpacesFromSuper(Marker marker, String parentSpaceId);

  /**
   * Removes {@code storage.params.lazyTable} in one conditional operation of the store, never by storing a loaded
   * configuration. See {@link #clearLazyTable(Marker, String, String, String, String)} for the conditions and the results.
   */
  protected abstract Future<ClearResult> clearLazyTableFlag(Marker marker, String spaceId, String connectorId, String tableName);

  /**
   * Sets {@code active} to false in one conditional operation of the store, never by storing a loaded configuration. See
   * {@link #deactivate(Marker, String)} for the result.
   */
  protected abstract Future<Boolean> deactivateSpace(Marker marker, String spaceId);

  public void invalidateCache(String spaceId) {
    cache.remove(spaceId);
    new InvalidateSpaceCacheMessage().withId(spaceId).withGlobalRelay(true).broadcast();
  }

  public enum ClearResult {
    REMOVED,
    ABSENT,
    CONDITION_FAILED
  }

  public static class SpaceAuthorizationCondition {
    public boolean anonymous;
    public Set<String> spaceIds;
    public Set<String> ownerIds;
    public Set<String> packages;
  }

  public static class SpaceSelectionCondition extends SpaceAuthorizationCondition {

    public boolean shared = true;
    public boolean negateOwnerIds = false;
    public String tagId;
    public String region;
    public String prefix;
  }

  public static class InvalidateSpaceCacheMessage extends RelayedMessage {

    private String id;

    public String getId() {
      return id;
    }

    public void setId(String id) {
      this.id = id;
    }

    public InvalidateSpaceCacheMessage withId(String id) {
      this.id = id;
      return this;
    }

    @Override
    protected void handleAtDestination() {
      cache.remove(id);
    }
  }
}

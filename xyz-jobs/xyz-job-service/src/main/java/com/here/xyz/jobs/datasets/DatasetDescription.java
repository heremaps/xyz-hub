/*
 * Copyright (C) 2017-2025 HERE Europe B.V.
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

package com.here.xyz.jobs.datasets;

import static com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonTypeInfo.Id;
import com.fasterxml.jackson.annotation.JsonView;
import com.here.xyz.Typed;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.datasets.DatasetDescription.Map;
import com.here.xyz.jobs.datasets.DatasetDescription.Space;
import com.here.xyz.jobs.datasets.filters.FilteringSource;
import com.here.xyz.filters.Filters;
import com.here.xyz.jobs.datasets.streams.Notifications;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.JobCompiler.CompilationError;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.models.hub.Space.Extension;
import com.here.xyz.util.Async;
import com.here.xyz.util.geo.GeometryValidator;
import com.here.xyz.util.web.HubWebClient;
import com.here.xyz.util.web.XyzWebClient.ErrorResponseException;
import com.here.xyz.util.web.XyzWebClient.WebClientException;
import io.vertx.core.Future;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

@JsonIgnoreProperties(ignoreUnknown = true)
@JsonTypeInfo(use = Id.NAME, property = "type")
@JsonSubTypes({
    @JsonSubTypes.Type(value = Map.class, name = "Map"),
    @JsonSubTypes.Type(value = Space.class, name = "Space"),
    @JsonSubTypes.Type(value = Spaces.class, name = "Spaces"),
    @JsonSubTypes.Type(value = Files.class, name = "Files"),
    @JsonSubTypes.Type(value = Notifications.class, name = "Notifications"),
    @JsonSubTypes.Type(value = Datasets.class, name = "Datasets"),
    @JsonSubTypes.Type(value = System.class, name = "System")
})
@JsonInclude(NON_DEFAULT)
public abstract class DatasetDescription implements Typed {

  /**
   * @return the (primary) key of this DatasetDescription to search for it in the persistence layer.
   *  Returning null means that any other key is matched.
   */
  @JsonIgnore
  public abstract String getKey();

  @JsonIgnore
  public Set<String> getResourceKeys() {
    String primaryKey = getKey();
    return primaryKey == null ? Set.of() : Set.of(primaryKey);
  }

  /**
   * Declares the claims of a job on the resources of this dataset, in addition to the claims of the job's steps.
   * The job service calls it at submit to compute the job's access plan.
   * <p>
   * The declaration counts only if the exact class of the dataset declares this method itself
   * (see {@link com.here.xyz.jobs.steps.claims.ClaimDeclarations#declaresItself(Class, String, Class[])}), so a subclass that
   * does not override it is undeclared.
   * Returning null (the default) means that the dataset is undeclared, and the job gets no access plan.
   * An empty list means that the dataset adds no claims.
   *
   * @param asTarget Whether this dataset is the target (true) or the source (false) of the job
   * @return The claims of the job on the resources of this dataset, or null if they are not declared
   */
  public List<Claim> declareClaims(boolean asTarget) {
    return null;
  }

  /**
   * May be overridden by implementing subclasses to perform some long-running preparations for the dataset.
   * (e.g., finding all sub-resources of a resource within an external system)
   * @return
   */
  public Future<Void> prepare() {
    return Future.succeededFuture();
  }

  /**
   * Replaces each version ref of this dataset by its pin in the specified record, and resolves and records the refs that are not
   * pinned yet.
   * {@link com.here.xyz.jobs.steps.JobCompiler#compile(com.here.xyz.jobs.Job)} calls it on a copy of the source before each
   * compilation of a job whose compiler supports to be compiled again right before the start (see
   * {@link com.here.xyz.jobs.steps.compiler.JobCompilationInterceptor#supportsReplan()}), so that all compilations of the job read
   * the same versions.
   * The default implementation has nothing to pin.
   *
   * @param pinRecord The pins of the job, to be filled with the pins of the refs that are not pinned yet
   * @return A future that succeeds when all refs of this dataset are pinned
   */
  public Future<Void> pin(PinRecord pinRecord) {
    return Future.succeededFuture();
  }

  /**
   * A map, identified by its ID, read at its version ref.
   * <p>
   * Its version ref is not pinned (see {@link #pin(PinRecord)}): the Hub resolves version refs only for spaces, and nothing in the job
   * service defines which versioned resource the ID of a map refers to. Resolving the ID as a space ID would pin the version of a space
   * that happens to have that ID, or fail if there is none. None of the compilers of the job service reads a map.
   * A compiler that supports the replan (see {@link com.here.xyz.jobs.steps.compiler.JobCompilationInterceptor#supportsReplan()}) and
   * reads a map has to pin it itself, e.g., with a subclass that overrides {@link #pin(PinRecord)}. Otherwise, each compilation of its
   * jobs resolves the ref again.
   */
  public static class Map extends Identifiable implements VersionedSource<Map> {
    private Ref versionRef = new Ref(Ref.HEAD);

    @Override
    public Ref getVersionRef() {
      return versionRef;
    }

    @Override
    public void setVersionRef(Ref versionRef) {
      this.versionRef = versionRef;
    }

    @Override
    public Map withVersionRef(Ref versionRef) {
      setVersionRef(versionRef);
      return this;
    }
  }

  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class Space<T extends Space> extends Identifiable<T> implements FilteringSource<T>, VersionedSource<T> {
    @JsonView({Public.class, Static.class})
    private Filters filters;
    @JsonView({Public.class, Static.class})
    private Ref versionRef = new Ref(Ref.HEAD);
    @JsonIgnore
    private Optional<String> extendedSpaceId;
    private static final Async ASYNC = new Async(10, Job.class);

    @Override
    public Filters getFilters() {
      return filters;
    }

    @Override
    public void setFilters(Filters filters) {
      this.filters = filters;
      if(filters != null && filters.getSpatialFilter() != null && filters.getSpatialFilter().getGeometry() != null
        && GeometryValidator.isWorldBoundingBox(filters.getSpatialFilter().getGeometry())){
        //Remove spatialFilter if it is a world bounding box
        this.filters = null;
      }
    }

    @Override
    public T withFilters(Filters filters) {
      setFilters(filters);
      return (T) this;
    }

    @Override
    public Ref getVersionRef() {
      return versionRef;
    }

    @Override
    public void setVersionRef(Ref versionRef) {
      this.versionRef = versionRef;
    }

    @Override
    public T withVersionRef(Ref versionRef) {
      setVersionRef(versionRef);
      return (T) this;
    }

    @Override
    public Set<String> getResourceKeys() {
      Set<String> resourceKeys = new HashSet<>(super.getResourceKeys());

      if (extendedSpaceId != null && extendedSpaceId.isPresent())
        resourceKeys.add(extendedSpaceId.get());

      return resourceKeys;
    }

    @Override
    public List<Claim> declareClaims(boolean asTarget) {
      //The claims on a space come from the steps that read or write it
      return List.of();
    }

    @Override
    public Future<Void> prepare() {
      if (extendedSpaceId != null)
        return super.prepare();
      return super.prepare()
          .compose(v -> loadExtendedId())
          .compose(extendedSpaceId -> {
            this.extendedSpaceId = Optional.ofNullable(extendedSpaceId);
            return Future.succeededFuture();
          });
    }

    /**
     * Pins the version ref of this space, unless it is null or depicts all versions.
     * A ref that is not pinned yet is resolved in the context of the space's filters, which is the context that the steps resolve the
     * ref with (see TaskedSpaceBasedStep#prepare).
     */
    @Override
    public Future<Void> pin(PinRecord pinRecord) {
      Ref ref = getVersionRef();
      if (ref == null || ref.isAllVersions() || getKey() == null)
        return Future.succeededFuture();
      Ref existingPin = pinRecord.getPinnedRef(getKey(), ref);
      Future<Ref> pinned = existingPin != null ? Future.succeededFuture(existingPin) : resolveVersionRef(ref).map(resolvedRef -> {
        pinRecord.putPinnedRef(getKey(), ref, resolvedRef);
        return resolvedRef;
      });
      return pinned.map(pinnedRef -> {
        setVersionRef(pinnedRef);
        return null;
      });
    }

    private Future<Ref> resolveVersionRef(Ref ref) {
      if (ref.isOnlyNumeric())
        return Future.succeededFuture(ref);
      return ASYNC.run(() -> {
        try {
          return HubWebClient.getInstance(Config.instance.HUB_ENDPOINT).resolveRef(getId(),
              getFilters() != null ? getFilters().getContext() : null, ref);
        }
        catch (WebClientException e) {
          throw new CompilationError("Unable to pin the version ref \"" + ref + "\" of space " + getId() + ": " + e.getMessage(), e);
        }
      });
    }

    public Future<String> loadExtendedId() {
      return ASYNC.run(() -> {
        try {
          Extension extension = HubWebClient.getInstance(Config.instance.HUB_ENDPOINT).loadSpace(getId()).getExtension();
          return extension == null ? null : extension.getSpaceId();
        }
        catch (WebClientException e) {
          //Ignore if space is not present (anymore)
          if (!(e instanceof ErrorResponseException errorResponseException && errorResponseException.getStatusCode() == 404))
            throw new RuntimeException(e);
        }
        return null;
      });
    }
  }
}

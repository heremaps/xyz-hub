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

package com.here.xyz.jobs.steps.claims;

import static com.here.xyz.jobs.steps.claims.ClaimMode.READ_HEAD;
import static com.here.xyz.jobs.steps.claims.ClaimMode.READ_SNAPSHOT;
import static com.here.xyz.jobs.steps.claims.ClaimMode.STRUCTURAL;
import static com.here.xyz.jobs.steps.claims.ClaimMode.WRITE;
import static com.here.xyz.jobs.steps.claims.ClaimMode.WRITE_ABOVE;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonInclude.Include;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.here.xyz.XyzSerializable;
import java.util.Objects;

/**
 * The access of a job to one resource, identified by its resource key (for spaces, the space ID).
 * <p>
 * The mode is stored as a string, so that a mode which is unknown to this code version never makes a stored job undeserializable.
 * Such a claim is not valid, see {@link #isValid()}.
 * </p>
 * <p>
 * {@code version} is the version V a READ_SNAPSHOT reads (for a range, its end version) or H, the HEAD at submit, which a WRITE_ABOVE
 * writes above. A WRITE has no version. {@code versionsToKeep} is the history setting of the resource at submit.
 * </p>
 */
@JsonInclude(Include.NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonPropertyOrder({"mode", "version", "versionsToKeep"})
public final class Claim implements XyzSerializable {
  @JsonIgnore
  private String resourceKey;
  @JsonProperty
  private String mode;
  @JsonProperty
  private Long version;
  @JsonProperty
  private Long versionsToKeep;

  //Only needed for deserialization purposes
  private Claim() {}

  private Claim(String resourceKey, ClaimMode mode, Long version, Long versionsToKeep) {
    this.resourceKey = Objects.requireNonNull(resourceKey, "The resource key of a claim must not be null.");
    this.mode = mode.name();
    this.version = version;
    this.versionsToKeep = versionsToKeep;
  }

  /**
   * Reads version V of the resource.
   */
  public static Claim readSnapshot(String resourceKey, long version, long versionsToKeep) {
    return new Claim(resourceKey, READ_SNAPSHOT, version, versionsToKeep);
  }

  /**
   * Reads the current state of the resource.
   */
  public static Claim readHead(String resourceKey) {
    return new Claim(resourceKey, READ_HEAD, null, null);
  }

  /**
   * Writes versions above H, the HEAD at submit, into the resource.
   */
  public static Claim writeAbove(String resourceKey, long h, long versionsToKeep) {
    return new Claim(resourceKey, WRITE_ABOVE, h, versionsToKeep);
  }

  /**
   * Writes into the resource without a known HEAD at submit.
   */
  public static Claim write(String resourceKey) {
    return new Claim(resourceKey, WRITE, null, null);
  }

  /**
   * Changes the resource in a way that is not bound to versions.
   */
  public static Claim structural(String resourceKey) {
    return new Claim(resourceKey, STRUCTURAL, null, null);
  }

  /**
   * @return A copy of this claim for the provided resource key
   */
  Claim withResourceKey(String resourceKey) {
    Claim claim = new Claim();
    claim.resourceKey = resourceKey;
    claim.mode = mode;
    claim.version = version;
    claim.versionsToKeep = versionsToKeep;
    return claim;
  }

  /**
   * @return A copy of this claim with the provided versionsToKeep
   */
  Claim withVersionsToKeep(Long versionsToKeep) {
    Claim claim = withResourceKey(resourceKey);
    claim.versionsToKeep = versionsToKeep;
    return claim;
  }

  @JsonIgnore
  public String getResourceKey() {
    return resourceKey;
  }

  public String getMode() {
    return mode;
  }

  /**
   * @return The mode of this claim, or null if it is unknown to this code version
   */
  @JsonIgnore
  public ClaimMode getClaimMode() {
    return ClaimMode.of(mode);
  }

  public Long getVersion() {
    return version;
  }

  public Long getVersionsToKeep() {
    return versionsToKeep;
  }

  /**
   * @return Whether this claim can be evaluated: its mode is known, and a READ_SNAPSHOT or a WRITE_ABOVE carries a version
   */
  @JsonIgnore
  public boolean isValid() {
    ClaimMode claimMode = getClaimMode();
    return claimMode != null && (claimMode != READ_SNAPSHOT && claimMode != WRITE_ABOVE || version != null);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o)
      return true;
    if (!(o instanceof Claim other))
      return false;
    return Objects.equals(mode, other.mode) && Objects.equals(version, other.version)
        && Objects.equals(versionsToKeep, other.versionsToKeep);
  }

  @Override
  public int hashCode() {
    return Objects.hash(mode, version, versionsToKeep);
  }

  @Override
  public String toString() {
    return mode + (version != null ? "@" + version : "") + (versionsToKeep != null ? " (versionsToKeep=" + versionsToKeep + ")" : "");
  }
}

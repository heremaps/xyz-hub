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

import static com.here.xyz.jobs.steps.claims.ClaimMode.EXCLUSIVE;
import static com.here.xyz.jobs.steps.claims.ClaimMode.LIVE;
import static com.here.xyz.jobs.steps.claims.ClaimMode.SNAPSHOT;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonInclude.Include;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.here.xyz.XyzSerializable;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Map.Entry;
import java.util.TreeMap;

/**
 * The claims of one job, at most one per resource key. A job's plan is computed at submit from the claims its steps declare.
 * Two jobs that share a resource key may run concurrently only if their claims on every shared key are compatible, see
 * {@link #compatible(Claim, Claim)}.
 */
@JsonInclude(Include.NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonPropertyOrder({"schemaVersion", "claims"})
public final class AccessPlan implements XyzSerializable {
  /**
   * The schema version this code writes and evaluates. A plan with another schema version is not supported.
   */
  public static final int SCHEMA_VERSION = 1;
  /**
   * The minimum versionsToKeep that both claims must have for a SNAPSHOT and an EXCLUSIVE(H) on the same resource to be compatible.
   * The value comes from the design and may still be tuned.
   */
  public static final long MIN_VERSIONS_TO_KEEP = 1_000_000;
  /**
   * The number of versions by which a snapshot version V must stay above the retention bound H - versionsToKeep, so that the
   * versions written above H can not make V fall out of the history while it is read. The value comes from the design and may still
   * be tuned.
   */
  public static final long RETENTION_MARGIN = 100_000;

  @JsonProperty
  private int schemaVersion;
  private Map<String, Claim> claims;

  //Only needed for deserialization purposes
  private AccessPlan() {}

  private AccessPlan(Map<String, Claim> claims) {
    this.schemaVersion = SCHEMA_VERSION;
    this.claims = claims;
  }

  /**
   * Merges the provided claims into one claim per resource key, keeping the strictest one:
   * STRUCTURAL > EXCLUSIVE without H > EXCLUSIVE(H) > LIVE > SNAPSHOT. Within SNAPSHOT, the highest version is kept, within
   * EXCLUSIVE(H), the lowest H. A merged SNAPSHOT or EXCLUSIVE(H) gets the minimum of all versionsToKeep values present for the key.
   */
  public static AccessPlan of(Collection<Claim> claims) {
    Map<String, Claim> merged = new TreeMap<>();
    Map<String, Long> minVersionsToKeep = new TreeMap<>();
    for (Claim claim : claims) {
      String key = claim.getResourceKey();
      merged.merge(key, claim, AccessPlan::stricter);
      if (claim.getVersionsToKeep() != null)
        minVersionsToKeep.merge(key, claim.getVersionsToKeep(), Math::min);
    }

    for (Entry<String, Claim> entry : merged.entrySet()) {
      Claim claim = entry.getValue();
      boolean usesVersionsToKeep = claim.getClaimMode() == SNAPSHOT || claim.getClaimMode() == EXCLUSIVE && claim.getVersion() != null;
      entry.setValue(claim.withVersionsToKeep(usesVersionsToKeep ? minVersionsToKeep.get(entry.getKey()) : null));
    }
    return new AccessPlan(merged);
  }

  private static Claim stricter(Claim a, Claim b) {
    int rankA = rank(a), rankB = rank(b);
    if (rankA != rankB)
      return rankA > rankB ? a : b;
    if (a.getClaimMode() == SNAPSHOT)
      return a.getVersion() >= b.getVersion() ? a : b;
    if (a.getClaimMode() == EXCLUSIVE && a.getVersion() != null)
      return a.getVersion() <= b.getVersion() ? a : b;
    return a;
  }

  private static int rank(Claim claim) {
    ClaimMode mode = claim.getClaimMode();
    if (mode == null)
      //An unknown mode is kept, so that the plan is not supported
      return Integer.MAX_VALUE;
    return switch (mode) {
      case SNAPSHOT -> 0;
      case LIVE -> 1;
      case EXCLUSIVE -> claim.getVersion() != null ? 2 : 3;
      case STRUCTURAL -> 4;
    };
  }

  public int getSchemaVersion() {
    return schemaVersion;
  }

  /**
   * @return The claims by resource key, sorted by key
   */
  @JsonProperty
  public Map<String, Claim> getClaims() {
    return claims == null ? null : Collections.unmodifiableMap(claims);
  }

  @JsonProperty
  private void setClaims(Map<String, Claim> claims) {
    if (claims == null) {
      this.claims = null;
      return;
    }
    this.claims = new TreeMap<>();
    claims.forEach((key, claim) -> this.claims.put(key, claim == null ? null : claim.withResourceKey(key)));
  }

  /**
   * @return Whether this plan can be evaluated by this code version: it has the current schema version, and all its claims are valid
   */
  @JsonIgnore
  public boolean isSupported() {
    return schemaVersion == SCHEMA_VERSION && claims != null
        && claims.values().stream().allMatch(claim -> claim != null && claim.isValid());
  }

  /**
   * @return The first resource key in sorted order on which the claims of this plan and the other plan are not compatible, or null
   *  if there is none
   */
  public Conflict findConflict(AccessPlan other) {
    if (claims == null || other == null || other.claims == null)
      return null;
    for (Entry<String, Claim> entry : claims.entrySet()) {
      Claim otherClaim = other.claims.get(entry.getKey());
      if (otherClaim != null && !compatible(entry.getValue(), otherClaim))
        return new Conflict(entry.getKey(), entry.getValue(), otherClaim);
    }
    return null;
  }

  /**
   * Whether two claims on the same resource may be held concurrently.
   * <ul>
   *   <li>SNAPSHOT and LIVE are compatible with each other and with themselves.</li>
   *   <li>A SNAPSHOT@V and an EXCLUSIVE(H) are compatible only if V <= H, both claims carry versionsToKeep and for
   *   vtk = min(versionsToKeep of both): vtk > 1, vtk >= {@link #MIN_VERSIONS_TO_KEEP} and V > H - vtk + {@link #RETENTION_MARGIN}.
   *   </li>
   *   <li>Every other pair conflicts, i.e., every pair with an EXCLUSIVE without H or with a STRUCTURAL, LIVE with EXCLUSIVE and
   *   EXCLUSIVE with EXCLUSIVE. So does a claim with an unknown mode.</li>
   * </ul>
   */
  public static boolean compatible(Claim a, Claim b) {
    ClaimMode modeA = a.getClaimMode(), modeB = b.getClaimMode();
    if (isRead(modeA) && isRead(modeB))
      return true;
    if (modeA == SNAPSHOT && modeB == EXCLUSIVE)
      return snapshotCompatibleWithWrite(a, b);
    if (modeA == EXCLUSIVE && modeB == SNAPSHOT)
      return snapshotCompatibleWithWrite(b, a);
    return false;
  }

  private static boolean isRead(ClaimMode mode) {
    return mode == SNAPSHOT || mode == LIVE;
  }

  private static boolean snapshotCompatibleWithWrite(Claim snapshot, Claim write) {
    if (snapshot.getVersion() == null || write.getVersion() == null)
      return false;
    if (snapshot.getVersionsToKeep() == null || write.getVersionsToKeep() == null)
      return false;

    long v = snapshot.getVersion(), h = write.getVersion(),
        versionsToKeep = Math.min(snapshot.getVersionsToKeep(), write.getVersionsToKeep());
    return v <= h && versionsToKeep > 1 && versionsToKeep >= MIN_VERSIONS_TO_KEEP && v > h - versionsToKeep + RETENTION_MARGIN;
  }

  /**
   * Two incompatible claims of two plans on the same resource key.
   */
  public record Conflict(String resourceKey, Claim own, Claim other) {}
}

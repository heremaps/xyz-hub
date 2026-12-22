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

package com.here.xyz.jobs.datasets;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonCreator.Mode;
import com.fasterxml.jackson.annotation.JsonValue;
import com.here.xyz.models.hub.Ref;
import java.util.Map;
import java.util.Map.Entry;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The version numbers that the version refs of a job's source were pinned to when the job was compiled for the first time.
 * Per resource key (e.g., the space ID), it maps each submitted ref (e.g., "HEAD" or a tag) to the numeric ref it was resolved to,
 * e.g. <code>{"road": {"HEAD": "1234"}, "lane": {"IMP_R_26": "980"}}</code>.
 * <p>
 * Only jobs of compilers that support to be compiled again right before the start
 * (see {@link com.here.xyz.jobs.steps.compiler.JobCompilationInterceptor#supportsReplan()}) have a pin record.
 * All compilations of such a job run against a copy of its source in which the refs are replaced by their pins, so that each
 * compilation reads the same versions. An empty record marks such a job whose source has nothing to pin.
 */
public class PinRecord {
  private final Map<String, Map<String, Ref>> pins = new ConcurrentHashMap<>();

  public PinRecord() {}

  @JsonCreator(mode = Mode.DELEGATING)
  public PinRecord(Map<String, Map<String, Ref>> pins) {
    if (pins != null)
      pins.forEach((key, refs) -> {
        if (refs != null)
          refs.forEach((submittedRef, pinnedRef) -> this.pins.computeIfAbsent(key, k -> new ConcurrentHashMap<>())
              .put(submittedRef, pinnedRef));
      });
  }

  /**
   * @return A sorted copy of the pins: resource key -> submitted ref -> pinned ref
   */
  @JsonValue
  public Map<String, Map<String, Ref>> toMap() {
    Map<String, Map<String, Ref>> sorted = new TreeMap<>();
    pins.forEach((key, refs) -> sorted.put(key, new TreeMap<>(refs)));
    return sorted;
  }

  /**
   * @param key The resource key
   * @param submittedRef The ref as it was submitted
   * @return The ref that the submitted ref was pinned to, or null if it was not pinned yet
   */
  public Ref getPinnedRef(String key, Ref submittedRef) {
    Map<String, Ref> refs = pins.get(key);
    return refs == null ? null : refs.get(submittedRef.toString());
  }

  public void putPinnedRef(String key, Ref submittedRef, Ref pinnedRef) {
    pins.computeIfAbsent(key, k -> new ConcurrentHashMap<>()).put(submittedRef.toString(), pinnedRef);
  }

  /**
   * @param key The resource key
   * @param pinnedRef The pinned ref
   * @return The first submitted ref (in sorted order) of the resource that was pinned to the specified ref, or null if there is none.
   *  If several submitted refs of the resource were pinned to the same ref (e.g., <code>HEAD</code> and <code>10</code>, with HEAD
   *  pinned to 10), only the first of them is returned (here <code>10</code>), so the lookup can not tell those datasets apart.
   */
  public Ref getSubmittedRef(String key, Ref pinnedRef) {
    Map<String, Ref> refs = pins.get(key);
    if (refs == null || pinnedRef == null)
      return null;
    for (Entry<String, Ref> pin : new TreeMap<>(refs).entrySet())
      if (pinnedRef.equals(pin.getValue()))
        return new Ref(pin.getKey());
    return null;
  }
}

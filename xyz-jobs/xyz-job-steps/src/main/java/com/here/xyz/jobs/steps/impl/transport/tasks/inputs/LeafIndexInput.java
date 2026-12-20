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

package com.here.xyz.jobs.steps.impl.transport.tasks.inputs;

import com.here.xyz.jobs.steps.impl.transport.tasks.TaskPayload;
import java.util.Map;

/**
 * The task of one leaf of a hash-partitioned head, which builds the indexes and constraints of the leaf, one per task query. The
 * statements are built from the leaf and the datatypes (see BuildHashedHeadIndexes#leafStatements()). The datatypes are resolved once,
 * on a fresh run, so a resume builds the same indexes.
 *
 * @param leaf The name of the leaf
 * @param remainder The hash remainder of the leaf
 * @param onDemandDatatypes The datatype of each property path of an on-demand index, the same for all leaves, in the order of the
 *     builds
 */
public record LeafIndexInput(String leaf, int remainder, Map<String, String> onDemandDatatypes) implements TaskPayload {
}

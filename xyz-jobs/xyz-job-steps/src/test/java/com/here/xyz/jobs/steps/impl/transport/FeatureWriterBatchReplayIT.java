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
package com.here.xyz.jobs.steps.impl.transport;

import com.here.xyz.events.UpdateStrategy;
import com.here.xyz.events.UpdateStrategy.OnExists;
import com.here.xyz.events.UpdateStrategy.OnNotExists;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Loses the progress of a committed batch of the FeatureWriter import ({@code perform_import_from_tmp_table_task}, which writes with
 * {@code write_features}) and restarts the task by a retry or a resume. The restart must continue after the committed batch instead
 * of writing it a second time, so the target ends up exactly as after the single run of the batch.
 *
 * <p>Writing such a batch a second time is not idempotent: with history, every written row gets a further version; without
 * history, features without ID are duplicated and deletions in the DEFAULT context flip.</p>
 *
 * <p>The update strategies are the ones of a changeset ({@code Changeset.toModifications}): inserts and updates with
 * {@code onExists = REPLACE, onNotExists = CREATE}, deletions with {@code onExists = DELETE, onNotExists = RETAIN}. An import goes
 * through the FeatureWriter with the first one if the express writer is not used for it, e.g., for a target in the NEW_LAYOUT or with
 * express imports disabled.</p>
 *
 * <p>Needs postgres only.</p>
 */
class FeatureWriterBatchReplayIT extends TaskReplayITBase {
  enum Strategy {
    REPLACE_CREATE(new UpdateStrategy(OnExists.REPLACE, OnNotExists.CREATE, null, null),
        List.of(Kind.INSERT, Kind.UPDATE, Kind.DELETE_FLAGGED)),
    DELETE_RETAIN(new UpdateStrategy(OnExists.DELETE, OnNotExists.RETAIN, null, null),
        List.of(Kind.DELETE_PLAIN, Kind.DELETE_FLAGGED));

    final UpdateStrategy updateStrategy;
    final List<Kind> kinds;

    Strategy(UpdateStrategy updateStrategy, List<Kind> kinds) {
      this.updateStrategy = updateStrategy;
      this.kinds = kinds;
    }
  }

  static Stream<Arguments> batches() {
    List<Arguments> batches = new ArrayList<>();
    for (Strategy strategy : Strategy.values())
      for (Layout layout : Layout.values())
        for (boolean historyEnabled : new boolean[] {true, false})
          for (Kind kind : strategy.kinds)
            for (Restart restart : List.of(Restart.RETRY, Restart.RESUME))
              batches.add(Arguments.of(strategy, layout, historyEnabled, kind, restart));
    return batches.stream();
  }

  @ParameterizedTest(name = "{0}, {1}, history={2}, {3}, {4}")
  @MethodSource("batches")
  void lostProgressOfACommittedBatchIsNotWrittenAgain(Strategy strategy, Layout layout, boolean historyEnabled, Kind kind,
      Restart restart) throws Exception {
    Target target = createTarget(layout, historyEnabled);
    writePreState(target);
    ImportTask task = importTask(target, BATCH_SIZE_MB, Writer.FEATURE_WRITER, strategy.updateStrategy);
    assertCommittedBatchIsNotWrittenAgain("FeatureWriter " + strategy + ", " + layout + ", history=" + historyEnabled + ", " + kind
        + ", " + restart, task, input(layout, kind), restart);
  }
}

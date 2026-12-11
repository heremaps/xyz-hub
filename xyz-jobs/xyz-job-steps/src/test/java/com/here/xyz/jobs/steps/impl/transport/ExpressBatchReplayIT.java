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

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Loses the progress of a committed batch of the express writer ({@code perform_express_import_from_tmp_table_task}, which writes with
 * {@code execute_express_import_batch}) and restarts the task by a retry or a resume. The restart must continue after the committed
 * batch instead of writing it a second time, so the target ends up exactly as after the single run of the batch.
 *
 * <p>Writing such a batch a second time is not idempotent: with history, the rows get the time of the second run as
 * {@code updatedAt}; without history, deletions in the DEFAULT context flip.</p>
 *
 * <p>Needs postgres only.</p>
 */
class ExpressBatchReplayIT extends TaskReplayITBase {
  static Stream<Arguments> batches() {
    List<Arguments> batches = new ArrayList<>();
    for (Layout layout : Layout.values())
      for (boolean historyEnabled : new boolean[] {true, false})
        for (Kind kind : List.of(Kind.INSERT, Kind.UPDATE, Kind.DELETE_FLAGGED))
          for (Restart restart : List.of(Restart.RETRY, Restart.RESUME))
            batches.add(Arguments.of(layout, historyEnabled, kind, restart));
    return batches.stream();
  }

  @ParameterizedTest(name = "{0}, history={1}, {2}, {3}")
  @MethodSource("batches")
  void lostProgressOfACommittedBatchIsNotWrittenAgain(Layout layout, boolean historyEnabled, Kind kind, Restart restart)
      throws Exception {
    Target target = createTarget(layout, historyEnabled);
    writePreState(target);
    ImportTask task = importTask(target, BATCH_SIZE_MB, Writer.EXPRESS);
    assertCommittedBatchIsNotWrittenAgain("express, " + layout + ", history=" + historyEnabled + ", " + kind + ", " + restart, task,
        input(layout, kind), restart);
  }
}

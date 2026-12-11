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

import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.TaskStart.Kind.IMPORT_BATCH;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.TaskStart.Kind.IMPORT_FILE;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.TaskStart.Kind.RESEND_COMMITTED_OUTPUT;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.TaskStart;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput.ImportProgress;
import org.junit.jupiter.api.Test;

class ImportTaskStartTest {
  private static final ImportOutput PHASE_1_OUTPUT = new ImportOutput("4 rows imported", 1024, 7);

  @Test
  void importsTheFileWithoutStoredOutput() {
    assertEquals(new TaskStart(IMPORT_FILE, 1), TaskStart.of(true, null));
    assertEquals(new TaskStart(IMPORT_FILE, 1), TaskStart.of(false, null));
  }

  @Test
  void startsWithTheFirstBatchAfterACommittedPhase1() {
    assertEquals(new TaskStart(IMPORT_BATCH, 1), TaskStart.of(true, PHASE_1_OUTPUT));
  }

  @Test
  void continuesAfterTheLastCommittedBatch() {
    ImportOutput output = new ImportOutput(null, 1024, 7, new ImportProgress(false, 5, 8), null);

    assertEquals(new TaskStart(IMPORT_BATCH, 9), TaskStart.of(true, output));
  }

  @Test
  void startsWithTheFirstBatchForAProgressWithoutEndI() throws JsonProcessingException {
    ImportOutput output = XyzSerializable.deserialize("""
        {"type": "ImportOutput", "progress": {"type": "ImportOutput$ImportProgress", "tmpTableLoaded": true}}
        """, ImportOutput.class);

    assertEquals(new TaskStart(IMPORT_BATCH, 1), TaskStart.of(true, output));
  }

  @Test
  void reportsTheCommittedOutputOfAnImportIntoAnEmptyLayer() {
    assertEquals(RESEND_COMMITTED_OUTPUT, TaskStart.of(false, PHASE_1_OUTPUT).kind());
  }
}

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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.execution.DelegateStep;
import com.here.xyz.jobs.steps.execution.JobInternalDelegateStep;
import com.here.xyz.jobs.steps.execution.RunEmrJob;
import com.here.xyz.jobs.steps.impl.AnalyzeSpaceTable;
import com.here.xyz.jobs.steps.impl.CreateIndex;
import com.here.xyz.jobs.steps.impl.DropIndexes;
import com.here.xyz.jobs.steps.impl.S3MetricsCollectorStep;
import com.here.xyz.jobs.steps.impl.maintenance.MarkForMaintenance;
import com.here.xyz.jobs.steps.impl.maintenance.SpawnMaintenanceJobs;
import com.here.xyz.jobs.steps.impl.transport.CompressFiles;
import com.here.xyz.jobs.steps.impl.transport.CopySpace;
import com.here.xyz.jobs.steps.impl.transport.CopySpacePost;
import com.here.xyz.jobs.steps.impl.transport.CopySpacePre;
import com.here.xyz.jobs.steps.impl.transport.CountSpace;
import com.here.xyz.jobs.steps.impl.transport.ExportChangedTiles;
import com.here.xyz.jobs.steps.impl.transport.ExportSpaceToFiles;
import com.here.xyz.jobs.steps.impl.transport.GetNextSpaceVersion;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class ClaimDeclarationsTest {

  @BeforeAll
  static void initConfig() {
    if (Config.instance == null)
      new Config();
  }

  @Test
  void declaredClasses() {
    for (Class<?> type : List.of(ExportSpaceToFiles.class, TaskedImportFilesToSpace.class, GetNextSpaceVersion.class, CopySpace.class,
        CopySpacePost.class, DropIndexes.class, CreateIndex.class, AnalyzeSpaceTable.class, MarkForMaintenance.class, RunEmrJob.class,
        CompressFiles.class, S3MetricsCollectorStep.class, DelegateStep.class, JobInternalDelegateStep.class))
      assertTrue(ClaimDeclarations.declaresItself(type, "declareClaims"), type.getSimpleName() + " must be declared");
  }

  @Test
  void undeclaredClasses() {
    for (Class<?> type : List.of(ExportChangedTiles.class, CopySpacePre.class, CountSpace.class, SpawnMaintenanceJobs.class))
      assertFalse(ClaimDeclarations.declaresItself(type, "declareClaims"), type.getSimpleName() + " must be undeclared");
  }

  @Test
  void stepInstances() {
    assertTrue(ClaimDeclarations.isDeclared(new ExportSpaceToFiles()));
    assertFalse(ClaimDeclarations.isDeclared(new ExportChangedTiles()));
    assertFalse(ClaimDeclarations.isDeclared(null));
  }

  @Test
  void subclassOfADeclaredClassIsUndeclared() {
    assertFalse(ClaimDeclarations.isDeclared(new InheritingExport()));
  }

  @Test
  void subclassThatOverridesIsDeclared() {
    assertTrue(ClaimDeclarations.isDeclared(new OverridingExport()));
  }

  @Test
  void signatureMustMatchExactly() {
    assertFalse(ClaimDeclarations.declaresItself(ExportSpaceToFiles.class, "declareClaims", String.class));
    assertFalse(ClaimDeclarations.declaresItself(ExportSpaceToFiles.class, "declareSomethingElse"));
  }

  private static class InheritingExport extends ExportSpaceToFiles {}

  private static class OverridingExport extends ExportSpaceToFiles {
    @Override
    public List<Claim> declareClaims() {
      return super.declareClaims();
    }
  }
}

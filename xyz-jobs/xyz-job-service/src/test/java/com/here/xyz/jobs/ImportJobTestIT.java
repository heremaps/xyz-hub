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
package com.here.xyz.jobs;

import static com.here.xyz.util.Random.randomAlpha;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.datasets.DatasetDescription;
import com.here.xyz.jobs.datasets.Files;
import com.here.xyz.jobs.datasets.files.Csv;
import com.here.xyz.jobs.datasets.files.FileInputSettings;
import com.here.xyz.jobs.datasets.files.GeoJson;
import com.here.xyz.jobs.steps.JobCompiler;
import com.here.xyz.jobs.steps.compiler.ImportFromFiles;
import com.here.xyz.jobs.steps.inputs.InputsFromS3;
import com.here.xyz.models.geojson.implementation.Feature;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.jobs.datasets.files.FileFormat.EntityPerLine;
import com.here.xyz.models.hub.Space;
import com.here.xyz.models.hub.Space.ConnectorRef;
import io.vertx.core.json.JsonObject;
import java.util.HashMap;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.Map;


/**
 * TODO: Find issue why test are flickering on GitHub if we use three branches for index creations in
 * ImportFromFiles compiler. Till RC is not identified this test will be disabled
 */
@Disabled
public class ImportJobTestIT extends JobTest {
  /**
   * The bucket of the inputs provided with InputsFromS3. It must not be the bucket of the service (JOBS_S3_BUCKET), which is rejected as
   * an input location. It is created by the localstack setup scripts.
   */
  private static final String INPUT_BUCKET = "test-input-bucket";
  private final String inputPrefix = getClass().getSimpleName() + "_" + randomAlpha(5) + "/";
  private FeatureCollection setupFeatures;

  @BeforeEach
  public void setUp() {
    createSpace(new Space().withId(SPACE_ID).withVersionsToKeep(10000).withSearchableProperties(Map.of(
                    "foo1", true,
                    "foo2.nested", true,
                    "foo3.nested.array::array", true
            )
    ), false);
    setupFeatures = createKnownFeatures("setup", 10);
    putFeatureCollectionToSpace(SPACE_ID, setupFeatures);
  }

  @AfterEach
  public void cleanUpInputFiles() {
    cleanS3Files(INPUT_BUCKET, inputPrefix);
  }

  @Test
  public void testInvalidFormat() throws Exception {
    Job importJob = buildImportJob(new Files<>().withInputSettings(
                    new FileInputSettings()
                            .withFormat(new Csv().withEntityPerLine(EntityPerLine.Feature))));
    Assertions.assertThrows(JobCompiler.CompilationError.class, () ->
            new ImportFromFiles()
                    .compile(importJob));
  }

  @Test
  public void testImportWithUserFiles() throws Exception {
    FeatureCollection importFeatures = createKnownFeatures("import", 5);

    Job importJob = buildImportJob(new Files<>().withInputSettings(
            new FileInputSettings()
                    .withFormat(new GeoJson().withEntityPerLine(EntityPerLine.Feature)))
    );
    createAndStartJob(importJob, toGeoJsonLines(importFeatures));

    checkImportedFeatures(importFeatures);
  }

  @Disabled("Just for local testing purpose")
  @Test
  public void testImportWithReferencedS3Files() throws Exception {
    FeatureCollection importFeatures = createKnownFeatures("import", 5);
    uploadFileToS3(INPUT_BUCKET, inputPrefix + "file.json", S3ContentType.APPLICATION_JSON,
            toGeoJsonLines(importFeatures), false);

    Job importJob = buildImportJob(new Files<>().withInputSettings(
            new FileInputSettings()
                    .withFormat(new GeoJson().withEntityPerLine(EntityPerLine.Feature)))
    );

    //The "inputs" property is WRITE_ONLY and therefore not part of the serialized Job. Send it as raw JSON payload instead.
    JsonObject jobPayload = new JsonObject(XyzSerializable.serialize(importJob))
            .put("inputs", new JsonObject()
                    .put("inputs", new JsonObject(XyzSerializable.serialize(
                            new InputsFromS3().withBucket(INPUT_BUCKET).withPrefix(inputPrefix)))));

    createJob(jobPayload);

    startJob(importJob.getId());
    pollJobStatus(importJob.getId());

    checkImportedFeatures(importFeatures);
  }


  @Test
  public void testImportWithReferencedS3Files2() throws Exception {
    FeatureCollection importFeatures = createKnownFeatures("import", 5);
    uploadFileToS3(INPUT_BUCKET, inputPrefix + "file.json", S3ContentType.APPLICATION_JSON,
            toGeoJsonLines(importFeatures), false);

    Job importJob = buildImportJob(
            new Files<>().withInputSettings(
            new FileInputSettings()
                    .withFormat(new GeoJson().withEntityPerLine(EntityPerLine.Feature)))
    );

    createJob(importJob);

    addS3InputToJob(importJob.getId(), INPUT_BUCKET, inputPrefix);

    startJob(importJob.getId());
    pollJobStatus(importJob.getId());

    checkImportedFeatures(importFeatures);
  }

  /**
   * The wrapper's DropIndexes creates the table of a never-written lazy target, the import clears the flag once it has its version, and
   * the indices are created afterwards as for an eager target.
   */
  @Test
  public void testImportIntoLazySpace() throws Exception {
    String lazySpaceId = SPACE_ID + "-lazy";
    createSpace(new Space().withId(lazySpaceId).withStorage(new ConnectorRef().withId(LAZY_CONNECTOR))
        .withSearchableProperties(Map.of("foo1", true)), false);
    Assertions.assertTrue(isFlagged(lazySpaceId));
    FeatureCollection importFeatures = createKnownFeatures("import", 5);

    Job importJob = new Job()
        .withId(JOB_ID)
        .withDescription("Import Job Test")
        .withSource(new Files<>().withInputSettings(
            new FileInputSettings().withFormat(new GeoJson().withEntityPerLine(EntityPerLine.Feature))))
        .withTarget(new DatasetDescription.Space<>().withId(lazySpaceId));
    createAndStartJob(importJob, toGeoJsonLines(importFeatures));

    Assertions.assertEquals(RuntimeInfo.State.SUCCEEDED, getJobStatus(importJob.getId()).getState());
    Assertions.assertEquals(5, getFeaturesFromSmallSpace(lazySpaceId, null, false).getFeatures().size());
    Assertions.assertFalse(isFlagged(lazySpaceId));
    Assertions.assertTrue(loadSpace(lazySpaceId).isActive());
  }

  private void checkImportedFeatures(FeatureCollection importedFeatures) throws JsonProcessingException {
    Map<String, Feature> expected = new HashMap<>();
    setupFeatures.getFeatures().forEach(f -> expected.put(f.getId(), f));
    importedFeatures.getFeatures().forEach(f -> expected.put(f.getId(), f));

    Map<String, Feature> actual = getFeaturesFromSmallSpace(SPACE_ID, null, false)
            .getFeatures().stream().collect(Collectors.toMap(Feature::getId, f -> f));

    Assertions.assertEquals(expected.keySet(), actual.keySet());
    expected.forEach((id, exp) -> {
      Feature got = actual.get(id);
      Assertions.assertNotNull(got, "Missing feature " + id);
      //Skip the XyzNamespace which gets added during the write
      got.getProperties().setXyzNamespace(null);
      Assertions.assertEquals(XyzSerializable.serialize(exp.getGeometry()), XyzSerializable.serialize(got.getGeometry()));
      Assertions.assertEquals(XyzSerializable.serialize(exp.getProperties()), XyzSerializable.serialize(got.getProperties()));
    });
  }

  private Job buildImportJob(DatasetDescription source) {
    return new Job()
            .withId(JOB_ID)
            .withDescription("Import Job Test")
            .withSource(source)
            .withTarget(new DatasetDescription.Space<>().withId(SPACE_ID));
  }
}

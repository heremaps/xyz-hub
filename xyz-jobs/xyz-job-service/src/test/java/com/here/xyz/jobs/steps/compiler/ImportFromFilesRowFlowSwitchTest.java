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

package com.here.xyz.jobs.steps.compiler;

import static com.here.xyz.util.Random.randomAlpha;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.service.Config;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The setting {@code EMPTY_LAYER_IMPORT_FLOW} of the job service, read by {@link ImportFromFiles#rowFlowSelected()}. Needs no
 * services: it only sets the field on a job service config of its own.
 */
class ImportFromFilesRowFlowSwitchTest {
  private static final long LOG_TIMEOUT_MILLIS = 10_000;
  private Config previousServiceConfig;
  private com.here.xyz.jobs.steps.Config previousStepConfig;
  private Config config;

  /**
   * Creating a job service config also replaces the step config, so both are restored after each test.
   */
  @BeforeEach
  void createServiceConfig() {
    previousServiceConfig = Config.instance;
    previousStepConfig = com.here.xyz.jobs.steps.Config.instance;
    config = new Config();
  }

  @AfterEach
  void restoreConfigs() {
    Config.instance = previousServiceConfig;
    com.here.xyz.jobs.steps.Config.instance = previousStepConfig;
  }

  @Test
  void triggerWithoutAServiceConfig() {
    Config.instance = null;
    assertFalse(ImportFromFiles.rowFlowSelected());
  }

  @Test
  void triggerByDefault() {
    assertFalse(ImportFromFiles.rowFlowSelected());
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {"TRIGGER", "trigger"})
  void triggerForAnUnsetValueAndForTrigger(String value) {
    config.EMPTY_LAYER_IMPORT_FLOW = value;
    assertEquals(List.of(), errorsLoggedBy(() -> assertFalse(ImportFromFiles.rowFlowSelected())));
  }

  @ParameterizedTest
  @ValueSource(strings = {"ROWS", "rows"})
  void rowsInAnyCase(String value) {
    config.EMPTY_LAYER_IMPORT_FLOW = value;
    assertTrue(ImportFromFiles.rowFlowSelected());
  }

  @Test
  void anUnknownValueIsLoggedAndGivesTrigger() {
    config.EMPTY_LAYER_IMPORT_FLOW = "ROW";
    assertEquals(List.of("Unknown value \"ROW\" of the setting EMPTY_LAYER_IMPORT_FLOW, imports into empty layers use TRIGGER."),
        errorsLoggedBy(() -> assertFalse(ImportFromFiles.rowFlowSelected())));
  }

  /**
   * @return The ERROR messages of {@link ImportFromFiles} while running the action; the logging is asynchronous
   */
  private static List<String> errorsLoggedBy(Runnable action) {
    CapturingAppender appender = new CapturingAppender();
    Logger logger = (Logger) LogManager.getLogger(ImportFromFiles.class);
    appender.start();
    logger.addAppender(appender);
    try {
      action.run();
      //A marker logged after the action, at ERROR to pass any level: once it arrived, every event of the action has arrived too
      String marker = "Marker of " + ImportFromFilesRowFlowSwitchTest.class.getSimpleName() + " " + randomAlpha(8);
      logger.error(marker);
      long deadline = System.currentTimeMillis() + LOG_TIMEOUT_MILLIS;
      while (appender.events.stream().noneMatch(event -> marker.equals(event.getMessage().getFormattedMessage()))
          && System.currentTimeMillis() < deadline)
        Thread.sleep(20);
      return appender.events.stream()
          .filter(event -> event.getLevel() == Level.ERROR)
          .map(event -> event.getMessage().getFormattedMessage())
          .filter(message -> !message.equals(marker))
          .toList();
    }
    catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
    finally {
      logger.removeAppender(appender);
      appender.stop();
    }
  }

  private static class CapturingAppender extends AbstractAppender {
    private final List<LogEvent> events = new CopyOnWriteArrayList<>();

    CapturingAppender() {
      super(ImportFromFilesRowFlowSwitchTest.class.getSimpleName() + "-" + randomAlpha(5), null, null, true, Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      events.add(event.toImmutable());
    }
  }
}
